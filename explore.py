import sys
from pathlib import Path
import duckdb

data_dir= Path(sys.argv[1] if len(sys.argv) > 1 else "coherent-clinical-data-csv")
con= duckdb.connect()

files= ["patients", "conditions", "observations", "medications"]

for name in files:
    p= str(data_dir / f"{name}.csv").replace("\\", "/")
    con.execute(f"CREATE VIEW {name} AS SELECT * FROM read_csv_auto('{p}', all_varchar=true)")
    cols= [r[0] for r in con.execute(f"DESCRIBE {name}").fetchall()]
    total= con.execute(f"SELECT COUNT(*) FROM {name}").fetchone()[0]
    distinct= con.execute(f"SELECT COUNT(*) FROM (SELECT DISTINCT * FROM {name})").fetchone()[0]
    print(f"\n=== {name}.csv | rows={total} | exact_dupes={total-distinct} ===")
    print("Columns:", cols)

print("\n=== Sample dates ===")
print("patients BIRTHDATE:", con.execute("SELECT DISTINCT length(BIRTHDATE), BIRTHDATE FROM patients WHERE BIRTHDATE IS NOT NULL LIMIT 5").fetchall())
print("conditions START:", con.execute("SELECT DISTINCT length(START), START FROM conditions WHERE START IS NOT NULL LIMIT 5").fetchall())
print("medications START:", con.execute("SELECT DISTINCT length(START), START FROM medications WHERE START IS NOT NULL LIMIT 5").fetchall())
print("observations DATE:", con.execute("SELECT DISTINCT length(DATE), DATE FROM observations WHERE DATE IS NOT NULL LIMIT 5").fetchall())

print("\n=== Blank/NULL key checks ===")
print("patients blank Id/BIRTHDATE:", con.execute("""
    SELECT count(*) FILTER (WHERE trim(coalesce(Id,''))=''),
            count(*) FILTER (WHERE trim(coalesce(BIRTHDATE,''))='')
    FROM patients
""").fetchone())
print("conditions blank PATIENT/CODE/START:", con.execute("""
    SELECT count(*) FILTER (WHERE trim(coalesce(PATIENT,''))=''),
            count(*) FILTER (WHERE trim(coalesce(CODE,''))=''),
            count(*) FILTER (WHERE trim(coalesce(START,''))='')
    FROM conditions
""").fetchone())
print("medications blank PATIENT/CODE/START/DESC:", con.execute("""
    SELECT count(*) FILTER (WHERE trim(coalesce(PATIENT,''))=''),
            count(*) FILTER (WHERE trim(coalesce(CODE,''))=''),
            count(*) FILTER (WHERE trim(coalesce(START,''))=''),
            count(*) FILTER (WHERE trim(coalesce(DESCRIPTION,''))='')
    FROM medications
""").fetchone())
print("observations blank PATIENT/CODE/DATE/VALUE/UNITS:", con.execute("""
    SELECT count(*) FILTER (WHERE trim(coalesce(PATIENT,''))=''),
            count(*) FILTER (WHERE trim(coalesce(CODE,''))=''),
            count(*) FILTER (WHERE trim(coalesce(DATE,''))=''),
            count(*) FILTER (WHERE trim(coalesce(VALUE,''))=''),
            count(*) FILTER (WHERE trim(coalesce(UNITS,''))='')
    FROM observations
""").fetchone())

print("\n=== Orphan PATIENT checks (not in patients.csv) ===")
for t in ["conditions", "medications", "observations"]:
    n = con.execute(f"""
        SELECT COUNT(*) FROM {t}
        WHERE PATIENT NOT IN (SELECT Id FROM patients WHERE Id IS NOT NULL)
    """).fetchone()[0]
    print(f"{t}: {n}")

print("\n=== Diabetes SNOMED 44054006 & similar ===")
for r in con.execute("""
    SELECT CODE, DESCRIPTION, COUNT(*) FROM conditions
    WHERE CODE = '44054006' OR lower(DESCRIPTION) LIKE '%diabetes%'
    GROUP BY 1, 2 ORDER BY 3 DESC
""").fetchall():
    print(r)

print("\n=== Metformin rows in medications ===")
for r in con.execute("""
    SELECT CODE, DESCRIPTION, COUNT(*) FROM medications
    WHERE lower(DESCRIPTION) LIKE '%metformin%'
    GROUP BY 1, 2 ORDER BY 3 DESC
""").fetchall():
    print(r)

print("\n=== HbA1c (LOINC 4548-4) units & value check ===")
for r in con.execute("""
    SELECT UNITS, COUNT(*),
            COUNT(*) FILTER (WHERE TRY_CAST(VALUE AS DOUBLE) IS NULL) AS non_num,
            MIN(TRY_CAST(VALUE AS DOUBLE)), MAX(TRY_CAST(VALUE AS DOUBLE))
    FROM observations WHERE CODE = '4548-4'
    GROUP BY 1
""").fetchall():
    print(r)

print("\n=== Top lab codes with multiple units ===")
for r in con.execute("""
    SELECT CODE, DESCRIPTION, COUNT(DISTINCT UNITS) AS n_units,
            STRING_AGG(DISTINCT coalesce(UNITS, '<NULL>'), ', ') AS units
    FROM observations
    GROUP BY 1, 2 HAVING COUNT(DISTINCT UNITS) > 1
    LIMIT 15
""").fetchall():
    print(r)