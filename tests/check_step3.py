from pathlib import Path
import duckdb
from pipeline.ingest import ingest_csvs
from pipeline.normalize import normalize_all

con = duckdb.connect()
ingest_csvs(con, Path("coherent-clinical-data-csv"))
normalize_all(con)

print("\n--- RULE AUDIT ---")
for r in con.execute("SELECT * FROM rule_audit").fetchall():
    print(r)

print("\n--- GENERIC METFORMIN ---")
print(con.execute(
    "SELECT DISTINCT generic_name, COUNT(*) FROM clean_medications "
    "WHERE generic_name LIKE '%metformin%' GROUP BY 1"
).fetchall())

print("\n--- SAMPLE WRONG_LAB_UNIT ---")
for r in con.execute("""
    SELECT detail, COUNT(*) FROM quarantine
    WHERE reason = 'wrong_lab_unit'
    GROUP BY 1 ORDER BY 2 DESC LIMIT 10
""").fetchall():
    print(r)

print("\n--- WHY 70 MED IMPOSSIBLE_DATE ---")
print(con.execute("""
    SELECT
        COUNT(*) FILTER (WHERE _start < _birth) AS before_birth,
        COUNT(*) FILTER (WHERE _start > CURRENT_DATE) AS future_start,
        COUNT(*) FILTER (WHERE _stop < _start) AS stop_before_start
    FROM _m
    WHERE _birth IS NOT NULL AND _start IS NOT NULL AND (NOT _has_stop OR _stop IS NOT NULL)
""").fetchall())

print("\n--- MIXED UNIT CODES ---")
for r in con.execute("""
    SELECT trim(CODE), trim(DESCRIPTION), trim(UNITS), COUNT(*)
    FROM raw_observations
    WHERE trim(CODE) IN ('33914-3', '1920-8', '6768-6', '10834-0', '1742-6')
    GROUP BY 1, 2, 3 ORDER BY 1, 4 DESC
""").fetchall():
    print(r)

print("\n--- ANY OF THE 70 STOP<START MEDS METFORMIN? ---")
print(con.execute("""
    SELECT COUNT(*) FROM _m
    WHERE _stop < _start AND lower(DESCRIPTION) LIKE '%metformin%'
""").fetchone())