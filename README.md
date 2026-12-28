# Mini Clinical Data Platform

A reusable, privacy-preserving data pipeline that converts raw synthetic clinical CSVs into a clean, de-identified DuckDB store with an aggregate-only Query API and dark-mode web dashboard.

Built for **Dumroo Hackathon 2026 — Problem 3 (Healthcare)**.

## Research Question & Answer
> How many patients aged 18 or over when they started metformin, with type 2 diabetes (SNOMED `44054006`), had at least one HbA1c (LOINC `4548-4`, `%`) above `5.7%` after their first metformin date?

- **Answer (provided Coherent dataset):** **`66` patients**
- Funnel: `382` Diabetes (`44054006`) → `215` Metformin → `215` Adult (18+) T2D + Metformin → **`66`** with HbA1c `> 5.7%` on a **strictly later** calendar day (`>=` would wrongly return `70`).
- All dates use the literal calendar day written in the source CSV (no UTC-to-local timezone shift).

## Setup
```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

## Run Pipeline (One Command on Any Matching Folder)
```powershell
python run.py --data-dir path\to\your-csv-folder
```
Optional flags:
- `--out-dir out` (default: `out`)
- `--no-shift-dates` (disable per-patient date shifting)

## Launch Web Dashboard & Query API
```powershell
uvicorn pipeline.api:app --reload --port 8080
```
- Dashboard: `http://127.0.0.1:8080`
- Interactive Swagger docs: `http://127.0.0.1:8080/docs`

### Key Endpoints (Aggregate-Only, Counts `< 10` Refused)
- `GET /api/research-question` — core cohort count + funnel
- `GET /api/hba1c-bands` — before vs. after metformin HbA1c risk bands (`<10` masked)
- `GET /api/query/diagnosis?code=44054006`
- `GET /api/query/drug?name=metformin`
- `GET /api/query/lab?code=4548-4&op=>&value=5.7`
- `GET /api/summary` — table counts, quarantine summary, rule-by-rule audit log
- `POST /api/query/reset-history` — resets session differencing-attack warning history

## Run Automated Bad-Input & Privacy Tests
Uses synthetic temporary data (does **not** require the 340 MB raw CSV folder):
```powershell
python -m pytest -v tests/test_bad_inputs.py
```

## Key Findings on the Provided Dataset
| Table | Loaded | Removed | Kept | Key Rule |
|---|---:|---:|---:|---|
| `patients.csv` | 3,539 | 0 | 3,539 | All IDs replaced with salted SHA-256 `P_...`; PII columns dropped |
| `conditions.csv` | 35,874 | 0 | 35,874 | Literal `YYYY-MM-DD` dates; exact `44054006` matching |
| `medications.csv` | 371,210 | 70 | 371,140 | `70` rows with `STOP < START` quarantined (0 metformin); `28,065` rows → `metformin` |
| `observations.csv` | 1,480,409 | 1,249 | 1,479,160 | `1,249` exact duplicates quarantined; `14,680` mixed-unit synonyms normalized |

- **PII leak check:** `PASS` (no banned columns, raw IDs, or SSNs in output tables or `quarantine`)
- **Date-shift check:** `PASS` (`unshifted = 66`, `shifted = 66`)

## Data & Secrets Notice
Raw CSV files (Coherent Data Set, MITRE, CC BY 4.0), generated `.duckdb` files, `.salt`, and any secrets are excluded via `.gitignore` and never committed.