import csv
from pathlib import Path
import duckdb
from fastapi.testclient import TestClient

from run import run_pipeline
import pipeline.api as api_mod
from pipeline.queries import count_by_diagnosis, count_by_lab


def _write_csv(path: Path, headers: list[str], rows: list[list[str]]) -> None:
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(headers)
        w.writerows(rows)


def _make_synthetic_dataset(data_dir: Path) -> None:
    """Create 12 valid synthetic T2D+metformin patients plus intentional bad inputs."""
    data_dir.mkdir(parents=True, exist_ok=True)
    p_rows, c_rows, m_rows, o_rows = [], [], [], []

    for i in range(1, 13):
        pid = f"SYN-{i:03d}"
        p_rows.append([
            pid, "1985-05-10", "", f"999-00-{i:04d}", "", "", "", f"Test{i}", f"Person{i}", "", "",
            "M", "white", "nonhispanic", "F", "TestCity", f"{i} Fake St", "Boston", "MA", "Suffolk", "02101",
            "42.3", "-71.0", "100", "50",
        ])
        c_rows.append(["2018-01-10", "", pid, f"E-{i}", "44054006", "Diabetes"])
        m_rows.append([
            "2020-01-15T10:00:00Z", "", pid, "PAY1", f"E-{i}", "860975",
            "24 HR Metformin hydrochloride 500 MG Extended Release Oral Tablet",
            "10", "5", "1", "10", "44054006", "Diabetes",
        ])
        # Valid HbA1c > 5.7 strictly after first metformin date (except SYN-012 stays <= 5.7)
        val = "6.8" if i <= 11 else "5.4"
        o_rows.append(["2020-06-20T23:55:00Z", pid, f"E-{i}", "4548-4", "HbA1c", val, "%", "numeric"])

    # BAD INPUT 1: Exact duplicate observation row (SYN-001)
    o_rows.append(o_rows[0])

    # BAD INPUT 2: HbA1c in WRONG unit (mg/dL)
    o_rows.append(["2020-07-01T10:00:00Z", "SYN-001", "E-B1", "4548-4", "HbA1c", "150", "mg/dL", "numeric"])

    # BAD INPUT 3: Convertible HbA1c in mmol/mol (48 mmol/mol -> 6.54%)
    o_rows.append(["2020-07-02T10:00:00Z", "SYN-012", "E-B2", "4548-4", "HbA1c", "48", "mmol/mol", "numeric"])

    # BAD INPUT 4: Impossible calendar date (Feb 30)
    o_rows.append(["2024-02-30T10:00:00Z", "SYN-002", "E-B3", "4548-4", "HbA1c", "7.1", "%", "numeric"])

    # BAD INPUT 5: Orphan record for unknown patient
    o_rows.append(["2020-08-01T10:00:00Z", "GHOST-999", "E-B4", "4548-4", "HbA1c", "8.0", "%", "numeric"])

    # BAD INPUT 6: Medication with STOP before START
    m_rows.append([
        "2021-05-10T09:00:00Z", "2021-05-01T09:00:00Z", "SYN-003", "PAY1", "E-B5", "860975",
        "24 HR Metformin hydrochloride 500 MG Extended Release Oral Tablet",
        "10", "5", "1", "10", "44054006", "Diabetes",
    ])

    _write_csv(
        data_dir / "patients.csv",
        ["Id", "BIRTHDATE", "DEATHDATE", "SSN", "DRIVERS", "PASSPORT", "PREFIX", "FIRST", "LAST", "SUFFIX",
         "MAIDEN", "MARITAL", "RACE", "ETHNICITY", "GENDER", "BIRTHPLACE", "ADDRESS", "CITY", "STATE",
         "COUNTY", "ZIP", "LAT", "LON", "HEALTHCARE_EXPENSES", "HEALTHCARE_COVERAGE"],
        p_rows,
    )
    _write_csv(data_dir / "conditions.csv", ["START", "STOP", "PATIENT", "ENCOUNTER", "CODE", "DESCRIPTION"], c_rows)
    _write_csv(
        data_dir / "medications.csv",
        ["START", "STOP", "PATIENT", "PAYER", "ENCOUNTER", "CODE", "DESCRIPTION",
         "BASE_COST", "PAYER_COVERAGE", "DISPENSES", "TOTALCOST", "REASONCODE", "REASONDESCRIPTION"],
        m_rows,
    )
    _write_csv(
        data_dir / "observations.csv",
        ["DATE", "PATIENT", "ENCOUNTER", "CODE", "DESCRIPTION", "VALUE", "UNITS", "TYPE"],
        o_rows,
    )


def test_bad_inputs_privacy_and_api(tmp_path: Path):
    data_dir = tmp_path / "data"
    out_dir = tmp_path / "out"
    _make_synthetic_dataset(data_dir)

    report = run_pipeline(data_dir, out_dir, shift_dates=True)

    # Privacy & date-shift guarantees
    assert report["pii_leak_check"]["passed"] is True
    assert report["date_shift_check"]["match"] is True
    # All 12 patients end up with HbA1c > 5.7% after first metformin (SYN-012 converted from 48 mmol/mol -> 6.54%)
    assert report["research_question"]["count"] == 12

    con = duckdb.connect(str(out_dir / "clinical.duckdb"), read_only=True)
    try:
        reasons = dict(con.execute("SELECT reason, COUNT(*) FROM quarantine GROUP BY 1").fetchall())
        assert reasons["exact_duplicate"] == 1
        assert reasons["wrong_lab_unit"] == 1
        assert reasons["invalid_date"] == 1
        assert reasons["orphan_patient"] == 1
        assert reasons["impossible_date"] == 1

        # Verify mmol/mol conversion happened
        conv = con.execute(
            "SELECT rows_affected FROM rule_audit WHERE rule_name='hba1c_converted_mmol_mol_to_pct'"
        ).fetchone()[0]
        assert conv == 1

        # Verify small-cell suppression (<10 refused)
        rare = count_by_lab(con, "4548-4", ">", 9.0)
        assert rare["suppressed"] is True and rare["count"] is None

        # Verify raw IDs and SSNs do NOT appear in patients or quarantine
        tables = {r[0] for r in con.execute("SHOW TABLES").fetchall()}
        assert "raw_patients" not in tables and "clean_patients" not in tables
        q_text = str(con.execute("SELECT detail FROM quarantine").fetchall())
        assert "SYN-" not in q_text and "999-00-" not in q_text

        # Valid diagnosis query >= 10 succeeds
        assert count_by_diagnosis(con, "44054006")["count"] == 12
    finally:
        con.close()

    # API test: small-cell block + differencing warning (12 vs 11 -> diff = 1)
    api_mod.DB_PATH = out_dir / "clinical.duckdb"
    api_mod._QUERY_HISTORY.clear()
    client = TestClient(api_mod.app)

    r_blocked = client.get("/api/query/lab?code=4548-4&op=>&value=9.0").json()
    assert r_blocked["suppressed"] is True

    r1 = client.get("/api/query/diagnosis?code=44054006").json()
    r2 = client.get("/api/query/lab?code=4548-4&op=>&value=6.6").json()
    assert r1["count"] == 12
    assert r2["count"] == 11
    assert "differencing_warning" in r2