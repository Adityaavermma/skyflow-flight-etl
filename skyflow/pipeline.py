"""Orchestrator: runs Extract -> Gate 1 -> Transform -> Gate 2 -> Load for each month.

Examples (run from the project folder):
    python -m skyflow.pipeline --year 2024 --months 1 2 3            # offline sample data
    python -m skyflow.pipeline --year 2024 --months 1 --source bts    # real BTS download
    python -m skyflow.pipeline --year 2024 --months 4 --break-schema  # see quarantine in action
"""
from __future__ import annotations

import argparse
import json
import logging
import shutil
import sys
from datetime import datetime
from pathlib import Path

import pandas as pd

from . import config, extract, load, quality
from .transform import transform

log = logging.getLogger("skyflow")


def setup_logging() -> None:
    config.ensure_dirs()
    fmt = "%(asctime)s %(levelname)-7s %(name)s: %(message)s"
    logging.basicConfig(level=logging.INFO, format=fmt, handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler(config.LOG_DIR / "pipeline.log", encoding="utf-8"),
    ])


def quarantine(raw_file: Path, batch_id: str, run_id: str,
               results: list[quality.CheckResult]) -> Path:
    """Hold the batch back: move the raw file aside and write a report explaining why."""
    target_dir = config.QUARANTINE_DIR / run_id
    target_dir.mkdir(parents=True, exist_ok=True)
    shutil.move(str(raw_file), target_dir / raw_file.name)
    report = {"batch_id": batch_id, "run_id": run_id,
              "checks": [r.to_dict() for r in results]}
    (target_dir / "quality_report.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    return target_dir


def run_batch(engine, year: int, month: int, source: str, n_flights: int,
              break_schema: bool, engine_name: str) -> bool:
    batch_id = f"{year}-{month:02d}"
    started = datetime.now()
    run_id = f"{batch_id}_{started:%Y%m%d_%H%M%S}"
    log.info("===== batch %s (run %s) =====", batch_id, run_id)

    # ---- Extract
    if source == "bts":
        raw_file = extract.download_bts_month(year, month)
    elif source == "sample":
        raw_file = extract.generate_sample(year, month, n_flights, break_schema=break_schema)
    else:  # "file": use whatever is already in data/raw
        raw_file = extract.raw_path(year, month)
        if not raw_file.exists():
            raise FileNotFoundError(raw_file)

    # ---- Gate 1: schema (header only - cheap, and works for both engines)
    header = pd.read_csv(raw_file, nrows=0)
    results = quality.check_raw_schema(header)
    rows_in = 0

    if not quality.failed_errors(results):
        # ---- Transform
        if engine_name == "spark":
            from .transform_spark import transform_spark
            clean, stats = transform_spark(raw_file)
        else:
            raw = extract.read_raw(raw_file)
            clean, stats = transform(raw)
        rows_in = stats.rows_in
        # ---- Gate 2: clean-batch checks
        results += quality.check_clean_batch(clean, stats, year, month)

    for r in results:
        level = logging.INFO if r.passed else (logging.ERROR if r.severity == "error" else logging.WARNING)
        log.log(level, "  [%s] %-28s %s", "PASS" if r.passed else r.severity.upper(), r.name, r.detail)

    failed = quality.failed_errors(results)
    if failed:
        where = quarantine(raw_file, batch_id, run_id, results)
        log.error("Batch %s QUARANTINED -> %s", batch_id, where)
        load.write_batch_log(engine, run_id=run_id, batch_id=batch_id, source_file=raw_file.name,
                             status="quarantined", rows_in=rows_in, rows_loaded=0,
                             failed_checks=[r.name for r in failed], started_at=started)
        return False

    # ---- Load
    loaded = load.load_batch(engine, clean, batch_id)
    load.write_batch_log(engine, run_id=run_id, batch_id=batch_id, source_file=raw_file.name,
                         status="loaded", rows_in=rows_in, rows_loaded=loaded,
                         failed_checks=[], started_at=started)
    log.info("Batch %s LOADED (%s rows)", batch_id, loaded)
    return True


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="SkyFlow flight-delay ETL")
    p.add_argument("--year", type=int, required=True)
    p.add_argument("--months", type=int, nargs="+", required=True)
    p.add_argument("--source", choices=["sample", "bts", "file"], default="sample")
    p.add_argument("--engine", choices=["pandas", "spark"], default="pandas")
    p.add_argument("--n-flights", type=int, default=20_000, help="rows per sample month")
    p.add_argument("--break-schema", action="store_true",
                   help="generate a sample file with a missing column to test quarantine")
    args = p.parse_args(argv)

    setup_logging()
    engine = load.get_engine()
    log.info("Database: %s", engine.url.render_as_string(hide_password=True))
    load.create_schema(engine)

    ok = [run_batch(engine, args.year, m, args.source, args.n_flights, args.break_schema,
                    args.engine) for m in args.months]
    log.info("Done: %s loaded, %s quarantined", sum(ok), len(ok) - sum(ok))
    return 0 if all(ok) else 1


if __name__ == "__main__":
    raise SystemExit(main())
