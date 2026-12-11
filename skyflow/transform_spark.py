"""T of ETL (PySpark engine): the same cleaning rules as transform.py, written for Spark.

Why have two engines? pandas is perfect while one month fits in memory
(~600k rows). Spark splits the work across cores / machines, so the same
logic scales to 30+ years of data. Comparing the two files side by side is
a good way to learn the Spark DataFrame API.

Requires: `pip install pyspark` and Java 17+ on your PATH.
Run with:  python -m skyflow.pipeline --year 2024 --month 1 --engine spark
"""
from __future__ import annotations

import logging
from pathlib import Path

import pandas as pd

from .transform import (CODE_COLUMNS, COLUMN_MAP, FLOAT_COLUMNS, KEY_COLUMNS, NATURAL_KEY,
                        TIME_COLUMNS, TransformStats)

log = logging.getLogger(__name__)


def get_spark():
    from pyspark.sql import SparkSession
    return (SparkSession.builder
            .appName("skyflow-transform")
            .master("local[*]")                       # use every CPU core on this machine
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate())


def transform_spark(raw_path: Path) -> tuple[pd.DataFrame, TransformStats]:
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    spark = get_spark()
    # inferSchema=False -> every column is a string, same "schema-on-read" idea as pandas
    sdf = spark.read.csv(str(raw_path), header=True, inferSchema=False)
    sdf = sdf.select([F.col(src).alias(dst) for src, dst in COLUMN_MAP.items()])
    rows_in = sdf.count()

    # 1. Standardize text
    for c in sdf.columns:
        trimmed = F.trim(F.col(c))
        sdf = sdf.withColumn(c, F.when(trimmed == "", None).otherwise(trimmed))
    for c in CODE_COLUMNS:
        sdf = sdf.withColumn(c, F.upper(F.col(c)))

    # 2. Types
    sdf = sdf.withColumn("flight_date", F.to_date("flight_date", "yyyy-MM-dd"))
    sdf = sdf.withColumn("flight_number", F.col("flight_number").cast("double").cast("int"))
    for c in TIME_COLUMNS:
        t = F.col(c).cast("double")
        t = F.when(t == 2400, 0).otherwise(t)
        valid = (t >= 0) & (t < 2400) & ((t % 100) < 60)
        sdf = sdf.withColumn(c, F.when(valid, F.round(t)).cast("int"))
    for c in FLOAT_COLUMNS:
        sdf = sdf.withColumn(c, F.col(c).cast("double"))
    for c in ("cancelled", "diverted"):
        sdf = sdf.withColumn(c, F.coalesce(F.col(c).cast("double"), F.lit(0.0)) > 0)

    stats = TransformStats(rows_in=rows_in)

    # 3. Exact duplicates
    before = rows_in
    sdf = sdf.dropDuplicates()
    after = sdf.count()
    stats.dropped["exact_duplicates"] = before - after

    # 4. Missing keys
    before = after
    sdf = sdf.dropna(subset=KEY_COLUMNS)
    after = sdf.count()
    stats.dropped["missing_key_fields"] = before - after

    # 5. Natural-key duplicates. dropDuplicates(subset) keeps an *arbitrary* row in
    #    Spark, so we use row_number() to make "keep the first" deterministic.
    before = after
    w = Window.partitionBy(*NATURAL_KEY).orderBy(F.col("dep_time").asc_nulls_last())
    sdf = sdf.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")
    after = sdf.count()
    stats.dropped["natural_key_duplicates"] = before - after

    # 6. Derived columns
    arrived = ~F.col("cancelled") & ~F.col("diverted")
    sdf = sdf.withColumn("arr_delayed_15", F.when(arrived, F.col("arr_delay") >= 15))
    sdf = sdf.withColumn("dep_hour", (F.col("crs_dep_time") / 100).cast("int"))

    # Spark -> pandas so load.py can stay engine-agnostic
    pdf = sdf.orderBy(*NATURAL_KEY).toPandas()
    pdf["flight_date"] = pd.to_datetime(pdf["flight_date"])
    for c in TIME_COLUMNS + ["flight_number", "dep_hour"]:
        pdf[c] = pdf[c].astype("Int64")
    pdf["arr_delayed_15"] = pdf["arr_delayed_15"].astype("boolean")
    stats.rows_out = len(pdf)
    log.info("Spark transform: %s rows in -> %s rows out, dropped %s",
             stats.rows_in, stats.rows_out, stats.dropped)
    return pdf, stats
