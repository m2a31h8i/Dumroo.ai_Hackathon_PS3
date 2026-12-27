import argparse
import json
from pathlib import Path
import duckdb

from pipeline.ingest import ingest_csvs
from pipeline.normalize import normalize_all
from pipeline.privacy import apply_privacy, get_or_create_salt
from pipeline.queries import get_summary, research_question, research_question_raw


def run_pipeline(data_dir: Path, out_dir: Path, shift_dates: bool = True) -> dict:
    out_dir.mkdir(parents=True, exist_ok=True)
    db_path = out_dir / "clinical.duckdb"
    if db_path.exists():
        db_path.unlink()

    salt = get_or_create_salt(out_dir / ".salt")
    con = duckdb.connect(str(db_path))
    try:
        ingest_csvs(con, data_dir)
        normalize_all(con)

        # Compute unshifted answer on clean_* tables just to verify date shifting preserves it
        unshifted_answer = None
        if shift_dates:
            unshifted_answer = _answer_from_clean(con)

        leak_check = apply_privacy(con, salt=salt, shift_dates=shift_dates)
        shifted_raw = research_question_raw(con)
        rq = research_question(con)
        summary = get_summary(con)
    finally:
        con.close()

    shift_check = None
    if shift_dates and unshifted_answer is not None:
        shift_check = {
            "unshifted_answer": unshifted_answer,
            "shifted_answer": shifted_raw["final_answer"],
            "match": unshifted_answer == shifted_raw["final_answer"],
        }

    report = {
        "data_dir": str(data_dir),
        "db_path": str(db_path),
        "date_shifted": shift_dates,
        "pii_leak_check": leak_check,
        "date_shift_check": shift_check,
        "research_question": rq,
        "summary": summary,
    }
    (out_dir / "pipeline_report.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    return report


def _answer_from_clean(con: duckdb.DuckDBPyConnection) -> int:
    return int(con.execute("""
        WITH diabetes AS (
            SELECT DISTINCT patient_raw_id FROM clean_conditions WHERE code = '44054006'
        ),
        first_met AS (
            SELECT patient_raw_id, MIN(start_date) AS first_met_date
            FROM clean_medications WHERE lower(generic_name) LIKE '%metformin%'
            GROUP BY patient_raw_id
        ),
        adults AS (
            SELECT fm.patient_raw_id, fm.first_met_date
            FROM first_met fm
            JOIN diabetes d ON fm.patient_raw_id = d.patient_raw_id
            JOIN clean_patients p ON fm.patient_raw_id = p.patient_raw_id
            WHERE (year(fm.first_met_date) - year(p.birth_date))
                - CASE WHEN (month(fm.first_met_date), day(fm.first_met_date))
                          < (month(p.birth_date), day(p.birth_date))
                       THEN 1 ELSE 0 END >= 18
        )
        SELECT COUNT(DISTINCT a.patient_raw_id)
        FROM adults a
        JOIN clean_observations o ON a.patient_raw_id = o.patient_raw_id
        WHERE o.code = '4548-4' AND o.unit = '%' AND o.value_num > 5.7
          AND o.obs_date > a.first_met_date
    """).fetchone()[0])


def main() -> None:
    parser = argparse.ArgumentParser(description="Mini Clinical Data Platform pipeline")
    parser.add_argument("--data-dir", type=Path, default=Path("coherent-clinical-data-csv"))
    parser.add_argument("--out-dir", type=Path, default=Path("out"))
    parser.add_argument("--no-shift-dates", action="store_true", help="Disable per-patient date shifting")
    args = parser.parse_args()

    report = run_pipeline(args.data_dir, args.out_dir, shift_dates=not args.no_shift_dates)
    print("\n=== PIPELINE COMPLETE ===")
    print("DB:", report["db_path"])
    print("Counts:", report["summary"]["counts"])
    print("PII leak check:", "PASS" if report["pii_leak_check"]["passed"] else "FAIL")
    if report["date_shift_check"]:
        sc = report["date_shift_check"]
        print(f"Date-shift invariant check: {'PASS' if sc['match'] else 'MISMATCH'} (unshifted={sc['unshifted_answer']}, shifted={sc['shifted_answer']})")
    print("Research question:", report["research_question"])
    print("\nQuarantine summary:")
    for q in report["summary"]["quarantine_by_reason"]:
        print(" ", q)


if __name__ == "__main__":
    main()