# Mini Clinical Data Platform — Design Summary & AI Log
**Dumroo Hackathon 2026 · Problem 3 (Healthcare)**

## 1. Architecture & Key Design Decisions
A single CLI command (`python run.py --data-dir <folder>`) runs four stages inside **DuckDB** (chosen over Postgres/Pandas for zero-setup deployment, plain SQL readability, and fast processing of 1.48M observations):

1. **Ingestion (`pipeline/ingest.py`):** Loads all four CSVs as plain text (`all_varchar=true`) with row numbers so malformed values are quarantined instead of silently coerced or dropped.
2. **Normalization (`pipeline/normalize.py`):**
   - **Calendar dates:** Extracts literal `YYYY-MM-DD` prefix (`LEFT(col, 10)`) and validates via `TRY_CAST`. Avoids UTC→IST drift (e.g., `2016-09-06T23:51:11Z` stays `2016-09-06`). Rejects impossible dates (`2024-02-30`), `STOP < START`, `event < birth`, and future dates.
   - **Duplicates & blanks:** Deduplicates exact rows (`1,249` observations quarantined). Blank required fields and orphan patients are quarantined. `51,831` non-HbA1c blank units (qualitative/text observations) are preserved as `NULL` and counted.
   - **Generic drugs:** Pure-SQL `regexp_replace` strips strengths, durations, dosage forms, and salts (`28,065` metformin rows → `metformin`).
   - **Lab units:** Normalizes HbA1c `mmol/mol → %` (`0.09148 * x + 2.152`), Globulin `10834-0` `g/dL → g/L` (`×10`, 10 rows), ALT/AST/ALP (`1742-6`, `1920-8`, `6768-6`) `[iU]/L → U/L` (30 rows), and eGFR `33914-3` `mL/min → mL/min/{1.73_m2}` (14,640 rows). Unrecognized units or HbA1c outside `2.0–25.0%` are quarantined.
   - **Result:** `3,539` patients, `35,874` conditions, `371,140` meds (`70` `STOP < START` quarantined, `0` metformin), `1,479,160` observations (`1,249` dupes quarantined). **Research answer: `66` patients** (funnel: `382` T2D → `215` metformin → `215` adult T2D+metformin → `66` with HbA1c `> 5.7%` strictly after first metformin date; `>=` would wrongly yield `70`).
3. **Privacy (`pipeline/privacy.py`):** Replaces raw IDs with salted SHA-256 pseudonyms (`P_...`) using `PIPELINE_SALT` env var or a gitignored local salt. Drops all direct/quasi-identifiers (`SSN`, `DRIVERS`, `PASSPORT`, names, `BIRTHPLACE`, `ADDRESS`, `CITY`, `COUNTY`, `ZIP`, `LAT`, `LON`) and deletes all `raw_*`/`clean_*` staging tables. An automated leak scanner checks banned columns, raw IDs, and SSNs across every final table including `quarantine` (**PASS**).
4. **Query API & UI (`pipeline/queries.py`, `pipeline/api.py`, `web/index.html`):** FastAPI read-only aggregate endpoints refusing counts `< 10`, with operator allowlisting against SQL injection and a dark-mode explorer dashboard.

## 2. Optional Bonuses Implemented
- **Per-patient date shifting:** Deterministic per-patient offset (`-365` to `+365` days) applied consistently across all four tables. Automatically verified on every run: **`unshifted = 66, shifted = 66` (PASS)**.
- **Two original features:**
  1. *Differencing-attack warning guard:* Flags consecutive queries whose counts differ by `1–9` (inspired by clinical safe-haven portals blocking subtraction leaks).
  2. *Before vs. After HbA1c risk bands:* Shows cohort distribution across `<5.7%`, `5.7–6.4%`, `6.5–7.9%`, `≥8.0%` before/after starting metformin with any bucket `<10` masked (researchers need clinical context beyond a single count).

## 3. Handling Differencing Attacks (Multi-Query Privacy)
Even with a `<10` minimum cell size, subtracting two overlapping queries (e.g., `66 - 65 = 1`) isolates an individual. In production, we would combine: (a) per-user **query auditing & rate limits**, (b) **rounded/noisy counts** (differential privacy Laplace noise or rounding to multiples of 5), (c) **fixed query dimensions / privacy budgets** preventing arbitrary ad-hoc filters, and (d) blocking pairs whose cohort overlap differs by `<10` (our API includes a lightweight session warning for the latter).

## 4. Bad-Input Tests (`tests/test_bad_inputs.py`)
Using an isolated synthetic dataset (no raw CSV dependency), pytest verifies **7 scenarios**: exact duplicate, HbA1c in `mg/dL` (quarantined), HbA1c `48 mmol/mol` (converted → `6.54%`), impossible date `2024-02-30` (quarantined), orphan patient `GHOST-999` (quarantined), `STOP < START` medication (quarantined), `<10` query refusal, differencing warning (`12` vs `11`), zero-PII leak, and date-shift invariance (`PASS`).

## 5. Limits & What We Left Out (and Why)
- **No multi-user auth / RBAC or persistent differential privacy budget:** Left out to keep the single-command local platform simple and inspectable within 24 hours; in production, sit behind SSO and track privacy loss across sessions.
- **Rule-based generic drug normalizer:** Handles common salts/forms/strengths cleanly for this dataset, though complex multi-ingredient brand names in unseen folders would benefit from an RxNorm lookup table.
- **No Postgres/MongoDB/LLM in the math path:** Intentionally omitted — DuckDB + SQL ensures exact, reproducible counts and zero API keys.
- **Leap-year edge case in date shifting:** Shifting by a fixed day offset can rarely nudge a birthday by 1 day across Feb 29; our run checks `unshifted == shifted` automatically.

## 6. AI Log (What We Used AI For, Mistakes, and Changes)
- **Used AI for:** Planning the architecture, drafting initial DuckDB/FastAPI/HTML/pytest code, explaining SQL traps, and structuring documentation.
- **What AI got wrong / what we fixed:**
  1. First drug-name normalizer used a DuckDB Python UDF requiring `numpy` → replaced with pure-SQL `regexp_replace` (faster on 371k rows, zero extra dependency).
  2. Initial `explore.py` grouped observations by `(CODE, DESCRIPTION)`, hiding **5 mixed-unit LOINC codes** whose descriptions differed slightly → spotted `14,680` quarantined rows and added exact synonym/unit conversion rules.
  3. Joined SQL query hit an ambiguous `CODE` reference → fixed with explicit `o.CODE`.
  4. Initial `explore.py` indentation error and PowerShell quoting/port `8000` (`WinError 10013`) issues → switched to module scripts and `--port 8080`.
  5. Test client dependency note missed `httpx2` (required by installed Starlette) and `python -m pytest` path handling → installed `httpx2` and updated docs.
- **Rejected AI suggestions:** Declined heavy 3D/gimmick UI effects, Postgres/MongoDB setup, and an LLM inside the query path to preserve exact SQL accuracy, simplicity, and live-call explainability.