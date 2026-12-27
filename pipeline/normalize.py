import duckdb
from pipeline.ingest import log_rule

SALT_WORDS = (
    "hydrochloride|hcl|sodium|potassium|calcium|maleate|tartrate|"
    "succinate|mesylate|acetate|sulfate|sulphate|phosphate|besylate|"
    "fumarate|citrate|lactate|bromide|chloride|carbonate|oxalate"
)
FORM_WORDS = (
    "extended release|delayed release|immediate release|sustained release|"
    "oral tablet|oral capsule|oral solution|oral suspension|chewable tablet|"
    "tablet|capsule|injection|injectable|solution|suspension|syrup|"
    "cream|ointment|patch|inhaler|spray|film|coated|prefilled syringe|"
    "disintegrating|enteric|er|xr|sr|dr|hr"
)


def _generic_drug_sql(col: str) -> str:
    s = f"lower(trim({col}))"
    s = rf"regexp_replace({s}, '\b[0-9]+(\.[0-9]+)?\s*(hr|hrs|hour|mg|mcg|g|ml|l|meq|iu|unit|units|%)(/[0-9]*(\.[0-9]+)?\s*(ml|l|hr))?\b', ' ', 'g')"
    s = rf"regexp_replace({s}, '\b({FORM_WORDS})\b', ' ', 'g')"
    s = rf"regexp_replace({s}, '\b({SALT_WORDS})\b', ' ', 'g')"
    s = rf"regexp_replace({s}, '[^a-z0-9/\s-]', ' ', 'g')"
    s = rf"regexp_replace({s}, '\b[0-9]+(\.[0-9]+)?\b', ' ', 'g')"
    s = rf"trim(regexp_replace({s}, '\s+', ' ', 'g'))"
    return f"NULLIF({s}, '')"


def _date_expr(col: str) -> str:
    """Keep literal calendar date YYYY-MM-DD (no timezone shift). Invalid -> NULL."""
    return (
        f"CASE WHEN regexp_matches(LEFT(trim(coalesce({col}, '')), 10), '^[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}$') "
        f"THEN TRY_CAST(LEFT(trim({col}), 10) AS DATE) ELSE NULL END"
    )


def _norm_unit_expr(code_col: str, unit_col: str) -> str:
    """Standardize known equivalent units before dominant-unit validation."""
    c = f"trim({code_col})"
    u = f"trim(coalesce({unit_col}, ''))"
    return f"""
        CASE
            WHEN {c} = '4548-4' AND lower({u}) = 'mmol/mol' THEN '%'
            WHEN {c} = '10834-0' AND {u} = 'g/dL' THEN 'g/L'
            WHEN {c} IN ('1742-6', '1920-8', '6768-6') AND {u} = '[iU]/L' THEN 'U/L'
            WHEN {c} = '33914-3' AND {u} = 'mL/min' THEN 'mL/min/{{1.73_m2}}'
            ELSE {u}
        END
    """


def _norm_val_expr(code_col: str, unit_col: str, val_col: str) -> str:
    c = f"trim({code_col})"
    u = f"trim(coalesce({unit_col}, ''))"
    v = f"TRY_CAST(trim({val_col}) AS DOUBLE)"
    return f"""
        CASE
            WHEN {c} = '4548-4' AND lower({u}) = 'mmol/mol' THEN round(0.09148 * {v} + 2.152, 2)
            WHEN {c} = '10834-0' AND {u} = 'g/dL' THEN round({v} * 10, 4)
            ELSE {v}
        END
    """


def _quarantine_and_log(con: duckdb.DuckDBPyConnection, table: str, reason: str, sql_insert: str) -> int:
    before = con.execute("SELECT COUNT(*) FROM quarantine").fetchone()[0]
    con.execute(sql_insert)
    added = con.execute("SELECT COUNT(*) FROM quarantine").fetchone()[0] - before
    log_rule(con, "normalization", table, reason, added)
    return added


def _dedup_table(con: duckdb.DuckDBPyConnection, name: str) -> None:
    cols = [r[0] for r in con.execute(f"DESCRIBE raw_{name}").fetchall() if r[0] != "_row_num"]
    part = ", ".join(f'"{c}"' for c in cols)
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE _dedup_{name} AS
        SELECT *, row_number() OVER (PARTITION BY {part} ORDER BY _row_num) AS _rn
        FROM raw_{name}
    """)
    _quarantine_and_log(con, name, "exact_duplicate", f"""
        INSERT INTO quarantine
        SELECT '{name}', _row_num, 'exact_duplicate', 'duplicate row removed'
        FROM _dedup_{name} WHERE _rn > 1
    """)
    con.execute(f"CREATE OR REPLACE TEMP TABLE stg_{name} AS SELECT * EXCLUDE (_rn) FROM _dedup_{name} WHERE _rn = 1")


def normalize_all(con: duckdb.DuckDBPyConnection) -> None:
    # 1. Deduplicate all 4 raw tables
    for t in ["patients", "conditions", "medications", "observations"]:
        _dedup_table(con, t)

    # 2. PATIENTS
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE _p AS
        SELECT
            *,
            {_date_expr('BIRTHDATE')} AS _birth,
            {_date_expr('DEATHDATE')} AS _death,
            trim(coalesce(DEATHDATE, '')) != '' AS _has_death
        FROM stg_patients
    """)
    _quarantine_and_log(con, "patients", "missing_required_field", """
        INSERT INTO quarantine
        SELECT 'patients', _row_num, 'missing_required_field', 'blank Id or BIRTHDATE'
        FROM _p WHERE trim(coalesce(Id, '')) = '' OR trim(coalesce(BIRTHDATE, '')) = ''
    """)
    _quarantine_and_log(con, "patients", "invalid_date", """
        INSERT INTO quarantine
        SELECT 'patients', _row_num, 'invalid_date', 'unparseable BIRTHDATE or DEATHDATE'
        FROM _p
        WHERE trim(coalesce(Id, '')) != '' AND trim(coalesce(BIRTHDATE, '')) != ''
          AND (_birth IS NULL OR (_has_death AND _death IS NULL))
    """)
    _quarantine_and_log(con, "patients", "impossible_date", """
        INSERT INTO quarantine
        SELECT 'patients', _row_num, 'impossible_date', 'birth out of range or death before birth'
        FROM _p
        WHERE _birth IS NOT NULL AND (NOT _has_death OR _death IS NOT NULL)
          AND (year(_birth) < 1850 OR _birth > CURRENT_DATE OR (_death IS NOT NULL AND _death < _birth))
    """)
    con.execute("""
        CREATE OR REPLACE TABLE clean_patients AS
        SELECT
            trim(Id) AS patient_raw_id,
            _birth AS birth_date,
            _death AS death_date,
            NULLIF(trim(GENDER), '') AS gender,
            NULLIF(trim(RACE), '') AS race,
            NULLIF(trim(ETHNICITY), '') AS ethnicity,
            NULLIF(trim(MARITAL), '') AS marital,
            NULLIF(trim(STATE), '') AS state,
            SSN, DRIVERS, PASSPORT, PREFIX, FIRST, LAST, SUFFIX, MAIDEN,
            BIRTHPLACE, ADDRESS, CITY, COUNTY, ZIP, LAT, LON
        FROM _p
        WHERE trim(coalesce(Id, '')) != ''
          AND _birth IS NOT NULL
          AND (NOT _has_death OR _death IS NOT NULL)
          AND year(_birth) >= 1850 AND _birth <= CURRENT_DATE
          AND (_death IS NULL OR _death >= _birth)
    """)
    log_rule(con, "normalization", "patients", "clean_rows_kept", con.execute("SELECT COUNT(*) FROM clean_patients").fetchone()[0])

    # 3. CONDITIONS
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE _c AS
        SELECT
            c.*,
            {_date_expr('c.START')} AS _start,
            {_date_expr('c.STOP')} AS _stop,
            trim(coalesce(c.STOP, '')) != '' AS _has_stop,
            p.birth_date AS _birth
        FROM stg_conditions c
        LEFT JOIN clean_patients p ON trim(c.PATIENT) = p.patient_raw_id
    """)
    _quarantine_and_log(con, "conditions", "missing_required_field", """
        INSERT INTO quarantine
        SELECT 'conditions', _row_num, 'missing_required_field', 'blank PATIENT, CODE, or START'
        FROM _c WHERE trim(coalesce(PATIENT,''))='' OR trim(coalesce(CODE,''))='' OR trim(coalesce(START,''))=''
    """)
    _quarantine_and_log(con, "conditions", "orphan_patient", """
        INSERT INTO quarantine
        SELECT 'conditions', _row_num, 'orphan_patient', 'PATIENT not in valid patients table'
        FROM _c
        WHERE trim(coalesce(PATIENT,''))!='' AND trim(coalesce(CODE,''))!='' AND trim(coalesce(START,''))!=''
          AND _birth IS NULL
    """)
    _quarantine_and_log(con, "conditions", "invalid_date", """
        INSERT INTO quarantine
        SELECT 'conditions', _row_num, 'invalid_date', 'unparseable START or STOP date'
        FROM _c
        WHERE _birth IS NOT NULL AND trim(coalesce(CODE,''))!='' AND trim(coalesce(START,''))!=''
          AND (_start IS NULL OR (_has_stop AND _stop IS NULL))
    """)
    _quarantine_and_log(con, "conditions", "impossible_date", """
        INSERT INTO quarantine
        SELECT 'conditions', _row_num, 'impossible_date', 'event before birth, in future, or stop before start'
        FROM _c
        WHERE _birth IS NOT NULL AND _start IS NOT NULL AND (NOT _has_stop OR _stop IS NOT NULL)
          AND (_start < _birth OR _start > CURRENT_DATE OR (_stop IS NOT NULL AND _stop < _start))
    """)
    con.execute("""
        CREATE OR REPLACE TABLE clean_conditions AS
        SELECT
            trim(PATIENT) AS patient_raw_id,
            _start AS start_date,
            _stop AS stop_date,
            trim(CODE) AS code,
            NULLIF(trim(DESCRIPTION), '') AS description
        FROM _c
        WHERE _birth IS NOT NULL AND trim(coalesce(CODE,''))!=''
          AND _start IS NOT NULL AND (NOT _has_stop OR _stop IS NOT NULL)
          AND _start >= _birth AND _start <= CURRENT_DATE
          AND (_stop IS NULL OR _stop >= _start)
    """)
    log_rule(con, "normalization", "conditions", "clean_rows_kept", con.execute("SELECT COUNT(*) FROM clean_conditions").fetchone()[0])

    # 4. MEDICATIONS
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE _m AS
        SELECT
            m.*,
            {_date_expr('m.START')} AS _start,
            {_date_expr('m.STOP')} AS _stop,
            trim(coalesce(m.STOP, '')) != '' AS _has_stop,
            p.birth_date AS _birth
        FROM stg_medications m
        LEFT JOIN clean_patients p ON trim(m.PATIENT) = p.patient_raw_id
    """)
    _quarantine_and_log(con, "medications", "missing_required_field", """
        INSERT INTO quarantine
        SELECT 'medications', _row_num, 'missing_required_field', 'blank PATIENT, CODE, START, or DESCRIPTION'
        FROM _m WHERE trim(coalesce(PATIENT,''))='' OR trim(coalesce(CODE,''))=''
                   OR trim(coalesce(START,''))='' OR trim(coalesce(DESCRIPTION,''))=''
    """)
    _quarantine_and_log(con, "medications", "orphan_patient", """
        INSERT INTO quarantine
        SELECT 'medications', _row_num, 'orphan_patient', 'PATIENT not in valid patients table'
        FROM _m
        WHERE trim(coalesce(PATIENT,''))!='' AND trim(coalesce(CODE,''))!=''
          AND trim(coalesce(START,''))!='' AND trim(coalesce(DESCRIPTION,''))!=''
          AND _birth IS NULL
    """)
    _quarantine_and_log(con, "medications", "invalid_date", """
        INSERT INTO quarantine
        SELECT 'medications', _row_num, 'invalid_date', 'unparseable START or STOP date'
        FROM _m
        WHERE _birth IS NOT NULL AND trim(coalesce(CODE,''))!='' AND trim(coalesce(START,''))!=''
          AND trim(coalesce(DESCRIPTION,''))!=''
          AND (_start IS NULL OR (_has_stop AND _stop IS NULL))
    """)
    _quarantine_and_log(con, "medications", "impossible_date", """
        INSERT INTO quarantine
        SELECT 'medications', _row_num, 'impossible_date', 'event before birth, in future, or stop before start'
        FROM _m
        WHERE _birth IS NOT NULL AND _start IS NOT NULL AND (NOT _has_stop OR _stop IS NOT NULL)
          AND (_start < _birth OR _start > CURRENT_DATE OR (_stop IS NOT NULL AND _stop < _start))
    """)
    con.execute(f"""
        CREATE OR REPLACE TABLE clean_medications AS
        SELECT
            trim(PATIENT) AS patient_raw_id,
            _start AS start_date,
            _stop AS stop_date,
            trim(CODE) AS code,
            trim(DESCRIPTION) AS raw_description,
            coalesce({_generic_drug_sql('DESCRIPTION')}, lower(trim(DESCRIPTION))) AS generic_name,
            NULLIF(trim(REASONCODE), '') AS reason_code,
            NULLIF(trim(REASONDESCRIPTION), '') AS reason_description
        FROM _m
        WHERE _birth IS NOT NULL AND trim(coalesce(CODE,''))!=''
          AND trim(coalesce(DESCRIPTION,''))!=''
          AND _start IS NOT NULL AND (NOT _has_stop OR _stop IS NOT NULL)
          AND _start >= _birth AND _start <= CURRENT_DATE
          AND (_stop IS NULL OR _stop >= _start)
    """)
    log_rule(con, "normalization", "medications", "clean_rows_kept", con.execute("SELECT COUNT(*) FROM clean_medications").fetchone()[0])

    # 5. OBSERVATIONS
    unit_norm_sql = _norm_unit_expr("CODE", "UNITS")
    val_norm_sql = _norm_val_expr("CODE", "UNITS", "VALUE")

    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE _dominant_units AS
        SELECT code, unit FROM (
            SELECT
                trim(CODE) AS code,
                ({unit_norm_sql}) AS unit,
                COUNT(*) AS cnt,
                row_number() OVER (PARTITION BY trim(CODE) ORDER BY COUNT(*) DESC) AS rn
            FROM stg_observations
            WHERE trim(coalesce(UNITS, '')) != ''
            GROUP BY 1, 2
        ) WHERE rn = 1
    """)
    unit_norm_o = _norm_unit_expr("o.CODE", "o.UNITS")
    val_norm_o = _norm_val_expr("o.CODE", "o.UNITS", "o.VALUE")
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE _o AS
        SELECT
            o.*,
            {_date_expr('o.DATE')} AS _date,
            TRY_CAST(trim(o.VALUE) AS DOUBLE) AS _val_num,
            ({val_norm_o}) AS _val_norm,
            lower(trim(coalesce(o.TYPE, ''))) AS _type,
            trim(coalesce(o.UNITS, '')) AS _unit_raw,
            ({unit_norm_o}) AS _unit_norm,
            d.unit AS _dom_unit,
            p.birth_date AS _birth
        FROM stg_observations o
        LEFT JOIN clean_patients p ON trim(o.PATIENT) = p.patient_raw_id
        LEFT JOIN _dominant_units d ON trim(o.CODE) = d.code
    """)
    _quarantine_and_log(con, "observations", "missing_required_field", """
        INSERT INTO quarantine
        SELECT 'observations', _row_num, 'missing_required_field', 'blank PATIENT, CODE, DATE, or VALUE'
        FROM _o WHERE trim(coalesce(PATIENT,''))='' OR trim(coalesce(CODE,''))=''
                   OR trim(coalesce(DATE,''))='' OR trim(coalesce(VALUE,''))=''
    """)
    _quarantine_and_log(con, "observations", "orphan_patient", """
        INSERT INTO quarantine
        SELECT 'observations', _row_num, 'orphan_patient', 'PATIENT not in valid patients table'
        FROM _o
        WHERE trim(coalesce(PATIENT,''))!='' AND trim(coalesce(CODE,''))!=''
          AND trim(coalesce(DATE,''))!='' AND trim(coalesce(VALUE,''))!=''
          AND _birth IS NULL
    """)
    _quarantine_and_log(con, "observations", "invalid_date", """
        INSERT INTO quarantine
        SELECT 'observations', _row_num, 'invalid_date', 'unparseable DATE'
        FROM _o
        WHERE _birth IS NOT NULL AND trim(coalesce(CODE,''))!='' AND trim(coalesce(VALUE,''))!=''
          AND _date IS NULL
    """)
    _quarantine_and_log(con, "observations", "impossible_date", """
        INSERT INTO quarantine
        SELECT 'observations', _row_num, 'impossible_date', 'observation before birth or in future'
        FROM _o
        WHERE _birth IS NOT NULL AND _date IS NOT NULL
          AND (_date < _birth OR _date > CURRENT_DATE)
    """)
    _quarantine_and_log(con, "observations", "non_numeric_value", """
        INSERT INTO quarantine
        SELECT 'observations', _row_num, 'non_numeric_value', 'code=' || trim(CODE) || ' non-numeric value'
        FROM _o
        WHERE _birth IS NOT NULL AND _date IS NOT NULL AND _date >= _birth AND _date <= CURRENT_DATE
          AND trim(coalesce(VALUE,''))!=''
          AND (_type = 'numeric' OR trim(CODE) = '4548-4')
          AND _val_num IS NULL
    """)

    # Count unit normalizations performed
    hba1c_conv = con.execute("""
        SELECT COUNT(*) FROM _o
        WHERE _birth IS NOT NULL AND _date IS NOT NULL AND _date >= _birth AND _date <= CURRENT_DATE
          AND trim(CODE) = '4548-4' AND _val_num IS NOT NULL
          AND lower(_unit_raw) = 'mmol/mol'
    """).fetchone()[0]
    log_rule(con, "normalization", "observations", "hba1c_converted_mmol_mol_to_pct", hba1c_conv)

    syn_conv = con.execute("""
        SELECT COUNT(*) FROM _o
        WHERE _birth IS NOT NULL AND _date IS NOT NULL AND _date >= _birth AND _date <= CURRENT_DATE
          AND _unit_raw != _unit_norm AND trim(CODE) != '4548-4'
    """).fetchone()[0]
    log_rule(con, "normalization", "observations", "unit_normalized_synonyms_and_globulin", syn_conv)

    _quarantine_and_log(con, "observations", "wrong_lab_unit", """
        INSERT INTO quarantine
        SELECT 'observations', _row_num, 'wrong_lab_unit',
               'code=' || trim(CODE) || ' unit=' || coalesce(NULLIF(_unit_raw,''), '<blank>')
        FROM _o
        WHERE _birth IS NOT NULL AND _date IS NOT NULL AND _date >= _birth AND _date <= CURRENT_DATE
          AND trim(coalesce(VALUE,''))!=''
          AND (
              (trim(CODE) = '4548-4' AND _val_num IS NOT NULL AND _unit_norm != '%')
              OR (trim(CODE) != '4548-4' AND _type = 'numeric' AND _val_num IS NOT NULL
                  AND _unit_norm != '' AND _dom_unit IS NOT NULL AND _unit_norm != _dom_unit)
          )
    """)
    _quarantine_and_log(con, "observations", "impossible_hba1c_value", """
        INSERT INTO quarantine
        SELECT 'observations', _row_num, 'impossible_hba1c_value', 'HbA1c % outside 2.0-25.0'
        FROM _o
        WHERE _birth IS NOT NULL AND _date IS NOT NULL AND _date >= _birth AND _date <= CURRENT_DATE
          AND trim(CODE) = '4548-4' AND _val_num IS NOT NULL
          AND _unit_norm = '%'
          AND _val_norm NOT BETWEEN 2.0 AND 25.0
    """)
    blank_non_hba1c = con.execute("""
        SELECT COUNT(*) FROM _o
        WHERE _birth IS NOT NULL AND _date IS NOT NULL AND _date >= _birth AND _date <= CURRENT_DATE
          AND trim(coalesce(VALUE,''))!=''
          AND trim(CODE) != '4548-4'
          AND _unit_raw = ''
    """).fetchone()[0]
    log_rule(con, "normalization", "observations", "blank_unit_kept_as_null_non_hba1c", blank_non_hba1c)

    con.execute("""
        CREATE OR REPLACE TABLE clean_observations AS
        SELECT
            trim(PATIENT) AS patient_raw_id,
            _date AS obs_date,
            trim(CODE) AS code,
            NULLIF(trim(DESCRIPTION), '') AS description,
            _val_norm AS value_num,
            CASE WHEN _type = 'text' THEN trim(VALUE) ELSE NULL END AS value_text,
            NULLIF(_unit_norm, '') AS unit,
            NULLIF(_type, '') AS obs_type
        FROM _o
        WHERE _birth IS NOT NULL
          AND _date IS NOT NULL AND _date >= _birth AND _date <= CURRENT_DATE
          AND trim(coalesce(VALUE,''))!=''
          AND (
              (trim(CODE) = '4548-4' AND _val_num IS NOT NULL AND _unit_norm = '%' AND _val_norm BETWEEN 2.0 AND 25.0)
              OR
              (trim(CODE) != '4548-4'
               AND (_type != 'numeric' OR _val_num IS NOT NULL)
               AND (_type != 'numeric' OR _unit_norm = '' OR _dom_unit IS NULL OR _unit_norm = _dom_unit))
          )
    """)
    log_rule(con, "normalization", "observations", "clean_rows_kept", con.execute("SELECT COUNT(*) FROM clean_observations").fetchone()[0])