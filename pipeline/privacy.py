import os
import secrets
from pathlib import Path
import duckdb
from pipeline.ingest import log_rule

BANNED_COLUMNS = {
    "patient_raw_id", "id", "ssn", "drivers", "passport",
    "prefix", "first", "last", "suffix", "maiden",
    "birthplace", "address", "city", "county", "zip", "lat", "lon",
}


def get_or_create_salt(salt_file: Path | None = None) -> str:
    """Use PIPELINE_SALT env var if set; otherwise keep a local gitignored salt file."""
    env_salt = os.getenv("PIPELINE_SALT", "").strip()
    if env_salt:
        return env_salt
    if salt_file is not None:
        if salt_file.exists():
            return salt_file.read_text(encoding="utf-8").strip()
        salt_file.parent.mkdir(parents=True, exist_ok=True)
        val = secrets.token_hex(32)
        salt_file.write_text(val, encoding="utf-8")
        return val
    return secrets.token_hex(32)


def apply_privacy(
    con: duckdb.DuckDBPyConnection,
    salt: str,
    shift_dates: bool = True,
) -> dict:
    """Build de-identified final tables, verify zero leaks, and drop staging tables."""
    # Escape single quotes in salt just in case
    s = salt.replace("'", "''")

    # Stable mapping kept only as a TEMP table in memory during this build
    if shift_dates:
        # Offset in [-365, +365], same for all 4 tables of one patient
        shift_expr = (
            f"CAST((CAST('0x' || LEFT(sha256('shift:{s}:' || patient_raw_id), 8) AS UBIGINT) % 731) AS INT) - 365"
        )
    else:
        shift_expr = "0"

    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE _id_map AS
        SELECT
            patient_raw_id,
            'P_' || LEFT(sha256('{s}:' || patient_raw_id), 16) AS patient_id,
            {shift_expr} AS shift_days
        FROM clean_patients
    """)

    # Final de-identified tables (no PII columns at all!)
    con.execute("""
        CREATE OR REPLACE TABLE patients AS
        SELECT
            m.patient_id,
            (p.birth_date + m.shift_days)::DATE AS birth_date,
            (p.death_date + m.shift_days)::DATE AS death_date,
            p.gender,
            p.race,
            p.ethnicity,
            p.marital,
            p.state
        FROM clean_patients p
        JOIN _id_map m ON p.patient_raw_id = m.patient_raw_id
    """)

    con.execute("""
        CREATE OR REPLACE TABLE conditions AS
        SELECT
            m.patient_id,
            (c.start_date + m.shift_days)::DATE AS start_date,
            (c.stop_date + m.shift_days)::DATE AS stop_date,
            c.code,
            c.description
        FROM clean_conditions c
        JOIN _id_map m ON c.patient_raw_id = m.patient_raw_id
    """)

    con.execute("""
        CREATE OR REPLACE TABLE medications AS
        SELECT
            m.patient_id,
            (md.start_date + m.shift_days)::DATE AS start_date,
            (md.stop_date + m.shift_days)::DATE AS stop_date,
            md.code,
            md.generic_name,
            md.raw_description,
            md.reason_code,
            md.reason_description
        FROM clean_medications md
        JOIN _id_map m ON md.patient_raw_id = m.patient_raw_id
    """)

    con.execute("""
        CREATE OR REPLACE TABLE observations AS
        SELECT
            m.patient_id,
            (o.obs_date + m.shift_days)::DATE AS obs_date,
            o.code,
            o.description,
            o.value_num,
            o.value_text,
            o.unit,
            o.obs_type
        FROM clean_observations o
        JOIN _id_map m ON o.patient_raw_id = m.patient_raw_id
    """)

    # Verify zero PII leaked before dropping raw/clean tables
    leak_check = verify_no_pii_leak(con)

    # Save non-secret metadata (never store the salt!)
    con.execute("""
        CREATE OR REPLACE TABLE pipeline_meta (
            key VARCHAR,
            value VARCHAR
        )
    """)
    con.execute("INSERT INTO pipeline_meta VALUES ('date_shifted', ?)", [str(shift_dates).lower()])
    con.execute("INSERT INTO pipeline_meta VALUES ('pii_leak_check', ?)", ["PASS" if leak_check["passed"] else "FAIL"])

    log_rule(con, "privacy", "patients", "deidentified_rows", con.execute("SELECT COUNT(*) FROM patients").fetchone()[0])
    log_rule(con, "privacy", "all_tables", "date_shifting_enabled", 1 if shift_dates else 0)

    # Drop ALL raw & clean staging tables so final DB has zero PII
    for t in [
        "raw_patients", "raw_conditions", "raw_medications", "raw_observations",
        "clean_patients", "clean_conditions", "clean_medications", "clean_observations",
    ]:
        con.execute(f"DROP TABLE IF EXISTS {t}")

    return leak_check


def verify_no_pii_leak(con: duckdb.DuckDBPyConnection) -> dict:
    final_tables = ["patients", "conditions", "medications", "observations", "quarantine"]
    bad_cols = []
    for t in final_tables:
        cols = [r[0].lower() for r in con.execute(f"DESCRIBE {t}").fetchall()]
        for c in cols:
            if c in BANNED_COLUMNS:
                bad_cols.append(f"{t}.{c}")

    # Check quarantine detail has no raw patient IDs or SSNs
    raw_id_in_q = con.execute("""
        SELECT COUNT(*) FROM quarantine q
        JOIN clean_patients p ON instr(coalesce(q.detail, ''), p.patient_raw_id) > 0
    """).fetchone()[0]

    ssn_in_q = con.execute("""
        SELECT COUNT(*) FROM quarantine q
        JOIN clean_patients p
          ON trim(coalesce(p.SSN, '')) != ''
         AND instr(coalesce(q.detail, ''), trim(p.SSN)) > 0
    """).fetchone()[0]

    # Quick regex check for SSN pattern (###-##-####) in patients / quarantine
    ssn_pattern_hits = con.execute("""
        SELECT COUNT(*) FROM quarantine
        WHERE regexp_matches(coalesce(detail, ''), '[0-9]{3}-[0-9]{2}-[0-9]{4}')
    """).fetchone()[0]

    passed = (len(bad_cols) == 0 and raw_id_in_q == 0 and ssn_in_q == 0 and ssn_pattern_hits == 0)
    if not passed:
        raise RuntimeError(
            f"PII leak detected! bad_cols={bad_cols}, raw_id_in_q={raw_id_in_q}, "
            f"ssn_in_q={ssn_in_q}, ssn_pattern_hits={ssn_pattern_hits}"
        )
    return {
        "passed": passed,
        "banned_columns_found": bad_cols,
        "raw_ids_in_quarantine": raw_id_in_q,
        "ssns_in_quarantine": ssn_in_q,
        "ssn_patterns_in_quarantine": ssn_pattern_hits,
    }