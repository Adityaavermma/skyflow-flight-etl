"""Run every query in sql/analytics/, print a preview and save the results.

    python -m skyflow.analyze

Outputs go to reports/: one CSV per query and a chart of the rolling delay.
"""
from __future__ import annotations

import pandas as pd

from . import config
from .load import get_engine


def read_query(path) -> str:
    sql = path.read_text(encoding="utf-8")
    # keep only the first statement (anything after the last ';' is notes)
    return sql[: sql.rfind(";")] if ";" in sql else sql


def run_all(show_rows: int = 8) -> dict[str, pd.DataFrame]:
    config.ensure_dirs()
    engine = get_engine()
    results = {}
    with engine.connect() as conn:
        for path in sorted((config.SQL_DIR / "analytics").glob("*.sql")):
            result = conn.exec_driver_sql(read_query(path))
            df = pd.DataFrame(result.fetchall(), columns=list(result.keys()))
            results[path.stem] = df
            df.to_csv(config.REPORTS_DIR / f"{path.stem}.csv", index=False)
            print(f"\n=== {path.stem}  ({len(df)} rows) ===")
            print(df.head(show_rows).to_string(index=False))

        runs = pd.read_sql("SELECT batch_id, status, rows_in, rows_loaded, failed_checks, started_at "
                           "FROM etl_batch_log ORDER BY started_at", conn)
        print("\n=== pipeline runs (etl_batch_log) ===")
        print(runs.to_string(index=False))
    plot_rolling(results.get("01_rolling_7day_delay"))
    return results


def plot_rolling(df: pd.DataFrame | None) -> None:
    if df is None or df.empty:
        return
    import matplotlib
    matplotlib.use("Agg")                      # draw to a file, no window needed
    import matplotlib.pyplot as plt

    df = df.assign(full_date=pd.to_datetime(df["full_date"]))
    fig, ax = plt.subplots(figsize=(11, 4))
    ax.bar(df["full_date"], df["avg_arr_delay"].astype(float), color="#c9d6e8", label="daily average")
    ax.plot(df["full_date"], df["rolling_7d_avg_delay"].astype(float), color="#1f4e8c",
            linewidth=2.2, label="rolling 7-day average")
    ax.set_ylabel("arrival delay (minutes)")
    ax.set_title("Average arrival delay per day")
    ax.legend(frameon=False)
    ax.spines[["top", "right"]].set_visible(False)
    fig.tight_layout()
    out = config.REPORTS_DIR / "rolling_7day_delay.png"
    fig.savefig(out, dpi=130)
    print(f"\nChart saved to {out}")


if __name__ == "__main__":
    run_all()
