import duckdb

MIN_CELL_SIZE = 10
ALLOWED_OPS = {">", ">=", "<", "<=", "="}


def _safe_count(count: int, label: str, extra: dict | None = None) -> dict:
    if count < MIN_CELL_SIZE:
        return {
            "query": label,
            "suppressed": True,
            "count": None,
            "message": f"Refused: count is under {MIN_CELL_SIZE} to protect patient privacy.",
        }
    out = {"query": label, "suppressed": False, "count": int(count)}
    if extra:
        out.update(extra)
    return out


def research_question_raw(con: duckdb.DuckDBPyConnection) -> dict:
    """
    Core hackathon question:
    Patients aged 18+ when they started metformin, with type 2 diabetes (44054006),
    and at least one HbA1c (4548-4, %) > 5.7 on a strictly later calendar day.
    """
    row = con.execute("""
        WITH diabetes AS (
            SELECT DISTINCT patient_id
            FROM conditions
            WHERE code = '44054006'
        ),
        first_metformin AS (
            SELECT patient_id, MIN(start_date) AS first_met_date
            FROM medications
            WHERE lower(generic_name) LIKE '%metformin%'
            GROUP BY patient_id
        ),
        eligible AS (
            SELECT
                fm.patient_id,
                fm.first_met_date,
                (year(fm.first_met_date) - year(p.birth_date))
                - CASE
                    WHEN (month(fm.first_met_date), day(fm.first_met_date))
                       < (month(p.birth_date), day(p.birth_date))
                    THEN 1 ELSE 0
                  END AS age_at_start
            FROM first_metformin fm
            JOIN diabetes d ON fm.patient_id = d.patient_id
            JOIN patients p ON fm.patient_id = p.patient_id
        ),
        adults AS (
            SELECT patient_id, first_met_date
            FROM eligible
            WHERE age_at_start >= 18
        ),
        high_hba1c_after AS (
            SELECT DISTINCT a.patient_id
            FROM adults a
            JOIN observations o ON a.patient_id = o.patient_id
            WHERE o.code = '4548-4'
              AND o.unit = '%'
              AND o.value_num > 5.7
              AND o.obs_date > a.first_met_date
        )
        SELECT
            (SELECT COUNT(*) FROM diabetes) AS diabetes_patients,
            (SELECT COUNT(*) FROM first_metformin) AS metformin_patients,
            (SELECT COUNT(*) FROM adults) AS adult_diabetes_metformin,
            (SELECT COUNT(*) FROM high_hba1c_after) AS final_answer
    """).fetchone()

    return {
        "diabetes_patients": int(row[0]),
        "metformin_patients": int(row[1]),
        "adult_diabetes_metformin": int(row[2]),
        "final_answer": int(row[3]),
    }


def research_question(con: duckdb.DuckDBPyConnection) -> dict:
    stats = research_question_raw(con)
    return _safe_count(
        stats["final_answer"],
        "Adults (18+) with T2D (44054006) on metformin with HbA1c > 5.7% after first metformin date",
        extra={
            "funnel": {
                "diabetes_patients": stats["diabetes_patients"] if stats["diabetes_patients"] >= MIN_CELL_SIZE else f"<{MIN_CELL_SIZE}",
                "metformin_patients": stats["metformin_patients"] if stats["metformin_patients"] >= MIN_CELL_SIZE else f"<{MIN_CELL_SIZE}",
                "adult_diabetes_metformin": stats["adult_diabetes_metformin"] if stats["adult_diabetes_metformin"] >= MIN_CELL_SIZE else f"<{MIN_CELL_SIZE}",
            }
        },
    )


def count_by_diagnosis(con: duckdb.DuckDBPyConnection, code: str) -> dict:
    code = code.strip()
    n = con.execute(
        "SELECT COUNT(DISTINCT patient_id) FROM conditions WHERE code = ?",
        [code],
    ).fetchone()[0]
    return _safe_count(n, f"diagnosis:{code}")


def count_by_drug(con: duckdb.DuckDBPyConnection, drug: str) -> dict:
    drug = drug.strip().lower()
    n = con.execute(
        "SELECT COUNT(DISTINCT patient_id) FROM medications WHERE lower(generic_name) LIKE ?",
        [f"%{drug}%"],
    ).fetchone()[0]
    return _safe_count(n, f"drug:{drug}")


def count_by_lab(con: duckdb.DuckDBPyConnection, code: str, op: str, value: float) -> dict:
    op = op.strip()
    if op not in ALLOWED_OPS:
        raise ValueError(f"Unsupported operator '{op}'. Allowed: {sorted(ALLOWED_OPS)}")
    code = code.strip()
    n = con.execute(
        f"SELECT COUNT(DISTINCT patient_id) FROM observations WHERE code = ? AND value_num {op} ?",
        [code, float(value)],
    ).fetchone()[0]
    return _safe_count(n, f"lab:{code} {op} {value}")


def get_summary(con: duckdb.DuckDBPyConnection) -> dict:
    tables = ["patients", "conditions", "medications", "observations", "quarantine"]
    counts = {t: int(con.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]) for t in tables}
    audit = [
        {"stage": r[0], "table": r[1], "rule": r[2], "rows_affected": int(r[3])}
        for r in con.execute("SELECT stage, table_name, rule_name, rows_affected FROM rule_audit").fetchall()
    ]
    q_reasons = [
        {"table": r[0], "reason": r[1], "count": int(r[2])}
        for r in con.execute(
            "SELECT source_table, reason, COUNT(*) FROM quarantine GROUP BY 1, 2 ORDER BY 3 DESC"
        ).fetchall()
    ]
    meta = dict(con.execute("SELECT key, value FROM pipeline_meta").fetchall())
    return {"counts": counts, "meta": meta, "quarantine_by_reason": q_reasons, "rule_audit": audit}


def get_catalog(con: duckdb.DuckDBPyConnection) -> dict:
    """Return safe dropdown options (only items with >= 10 patients)."""
    dx = con.execute(f"""
        SELECT code, COALESCE(MAX(description), code) AS label, COUNT(DISTINCT patient_id) AS n
        FROM conditions GROUP BY code HAVING n >= {MIN_CELL_SIZE}
        ORDER BY n DESC LIMIT 40
    """).fetchall()
    drugs = con.execute(f"""
        SELECT generic_name, COUNT(DISTINCT patient_id) AS n
        FROM medications GROUP BY generic_name HAVING n >= {MIN_CELL_SIZE}
        ORDER BY n DESC LIMIT 40
    """).fetchall()
    labs = con.execute(f"""
        SELECT code, COALESCE(MAX(description), code) AS label, MAX(unit) AS unit, COUNT(DISTINCT patient_id) AS n
        FROM observations WHERE value_num IS NOT NULL
        GROUP BY code HAVING n >= {MIN_CELL_SIZE}
        ORDER BY n DESC LIMIT 40
    """).fetchall()
    return {
        "diagnoses": [{"code": r[0], "label": r[1], "patients": int(r[2])} for r in dx],
        "drugs": [{"name": r[0], "patients": int(r[1])} for r in drugs],
        "labs": [{"code": r[0], "label": r[1], "unit": r[2] or "", "patients": int(r[3])} for r in labs],
    }

def hba1c_risk_bands(con: duckdb.DuckDBPyConnection) -> dict:
    """Aggregate HbA1c bands using each adult T2D patient's latest test before/on vs after first metformin."""
    rows = con.execute("""
        WITH diabetes AS (
            SELECT DISTINCT patient_id FROM conditions WHERE code = '44054006'
        ),
        first_met AS (
            SELECT patient_id, MIN(start_date) AS first_met_date
            FROM medications WHERE lower(generic_name) LIKE '%metformin%'
            GROUP BY patient_id
        ),
        adults AS (
            SELECT fm.patient_id, fm.first_met_date
            FROM first_met fm
            JOIN diabetes d ON fm.patient_id = d.patient_id
            JOIN patients p ON fm.patient_id = p.patient_id
            WHERE (year(fm.first_met_date) - year(p.birth_date))
                - CASE WHEN (month(fm.first_met_date), day(fm.first_met_date))
                          < (month(p.birth_date), day(p.birth_date))
                       THEN 1 ELSE 0 END >= 18
        ),
        labeled AS (
            SELECT
                a.patient_id,
                CASE WHEN o.obs_date <= a.first_met_date THEN 'before' ELSE 'after' END AS period,
                o.value_num,
                row_number() OVER (
                    PARTITION BY a.patient_id,
                        CASE WHEN o.obs_date <= a.first_met_date THEN 'before' ELSE 'after' END
                    ORDER BY o.obs_date DESC
                ) AS rn
            FROM adults a
            JOIN observations o ON a.patient_id = o.patient_id
            WHERE o.code = '4548-4' AND o.unit = '%' AND o.value_num IS NOT NULL
        ),
        bucketed AS (
            SELECT
                period,
                CASE
                    WHEN value_num < 5.7 THEN '<5.7%'
                    WHEN value_num < 6.5 THEN '5.7-6.4%'
                    WHEN value_num < 8.0 THEN '6.5-7.9%'
                    ELSE '>=8.0%'
                END AS band,
                COUNT(*) AS cnt
            FROM labeled WHERE rn = 1
            GROUP BY 1, 2
        )
        SELECT period, band, cnt FROM bucketed
    """).fetchall()

    bands = ["<5.7%", "5.7-6.4%", "6.5-7.9%", ">=8.0%"]
    raw = {("before", b): 0 for b in bands} | {("after", b): 0 for b in bands}
    for period, band, cnt in rows:
        raw[(period, band)] = int(cnt)

    def fmt(period: str) -> list[dict]:
        out = []
        for b in bands:
            n = raw[(period, b)]
            if n < MIN_CELL_SIZE:
                out.append({"band": b, "suppressed": True, "count": None})
            else:
                out.append({"band": b, "suppressed": False, "count": n})
        return out

    return {"before": fmt("before"), "after": fmt("after"), "min_cell_size": MIN_CELL_SIZE}