from pathlib import Path
import duckdb

TABLES = ["patients", "conditions", "medications", "observations"]


def init_audit_tables(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("""
        CREATE OR REPLACE TABLE quarantine (
            source_table VARCHAR,
            raw_row_num BIGINT,
            reason VARCHAR,
            detail VARCHAR
        )
    """)
    con.execute("""
        CREATE OR REPLACE TABLE rule_audit (
            stage VARCHAR,
            table_name VARCHAR,
            rule_name VARCHAR,
            rows_affected BIGINT
        )
    """)


def log_rule(con: duckdb.DuckDBPyConnection, stage: str, table: str, rule: str, count: int) -> None:
    con.execute(
        "INSERT INTO rule_audit VALUES (?, ?, ?, ?)",
        [stage, table, rule, int(count)],
    )


def ingest_csvs(con: duckdb.DuckDBPyConnection, data_dir: Path) -> dict[str, int]:
    """Load all four CSVs as VARCHAR so bad values are caught instead of auto-failed."""
    init_audit_tables(con)
    counts = {}

    for name in TABLES:
        csv_path = data_dir / f"{name}.csv"
        if not csv_path.exists():
            raise FileNotFoundError(f"Missing required file: {csv_path}")

        p = str(csv_path.resolve()).replace("\\", "/")
        con.execute(f"""
            CREATE OR REPLACE TABLE raw_{name} AS
            SELECT
                row_number() OVER () AS _row_num,
                *
            FROM read_csv_auto('{p}', all_varchar=true, header=true)
        """)
        n = con.execute(f"SELECT COUNT(*) FROM raw_{name}").fetchone()[0]
        counts[name] = n
        log_rule(con, "ingestion", name, "rows_loaded", n)

    return counts