# AI Log

Honest record of how AI was used while building the Mini Clinical Data Platform, what went wrong, and what was changed or rejected.

## What I Used AI For
- **Planning & tech stack:** Choosing DuckDB + FastAPI + pytest + vanilla HTML/JS so the pipeline runs fast on ~1.9M rows with plain, readable SQL.
- **Scaffolding code:** Drafting initial versions of `explore.py`, `pipeline/ingest.py`, `pipeline/normalize.py`, `pipeline/privacy.py`, `pipeline/queries.py`, `pipeline/api.py`, `run.py`, `web/index.html`, and `tests/test_bad_inputs.py`.
- **Debugging & verification:** Explaining DuckDB SQL errors, double-checking edge cases (literal calendar dates vs. UTC timezone shifts, strictly `>` vs `>=` for follow-up HbA1c, exact age calculation), and reviewing the privacy leak checks.
- **Docs & demo prep:** Structuring `README.md`, `docs/proposal.md`, and a short demo script.

## What AI Got Wrong (and How It Was Fixed)
1. **Python UDF requiring `numpy` (`pipeline/normalize.py`):** AI first wrote `generic_drug_name` as a DuckDB Python UDF, which failed because `numpy` wasn't installed. Replaced with pure-SQL `regexp_replace`, which is faster on 371k medication rows and avoids adding a heavy dependency.
2. **Missed mixed lab units (`explore.py`):** The initial unit check grouped by `(CODE, DESCRIPTION)`, which hid 5 LOINC codes whose descriptions differed slightly when their units differed. After inspecting the `wrong_lab_unit` quarantine output (`14,680` rows), I added exact unit synonym/conversion rules (`33914-3` `mL/min` -> `mL/min/{1.73_m2}`, `10834-0` `g/dL` -> `g/L` ×10, and `1742-6`/`1920-8`/`6768-6` `[iU]/L` -> `U/L`).
3. **Ambiguous SQL column (`pipeline/normalize.py`):** The joined `_o` query referenced unqualified `CODE` while joining `stg_observations o` and `_dominant_units d`. Fixed by qualifying `o.CODE`, `o.UNITS`, and `o.VALUE`.
4. **Indentation & quoting bugs:** Initial `explore.py` paste placed queries inside the `for` loop (fixed by un-indenting). PowerShell choked on escaped quotes inside `python -c` and blocked default port `8000` (`WinError 10013`) — switched to script modules and `--port 8080`.
5. **Missing `f`-string prefix (`pipeline/normalize.py`):** `clean_medications` query briefly lacked the `f` prefix needed to interpolate `_generic_drug_sql('DESCRIPTION')`. Fixed to `con.execute(f"""`.
6. **Test client dependency & import path (`tests/test_bad_inputs.py`):** Starlette required `httpx2` instead of `httpx`, and plain `pytest` missed root imports — installed `httpx2` and used `python -m pytest`.
7. **File placement:** `run.py` was initially saved under `pipeline/` and `proposal.md` at the root — moved them to `run.py` (root) and `docs/proposal.md`.

## What I Changed or Rejected
- **Rejected Postgres / MongoDB:** Skipped server/Docker setup; DuckDB stores everything in one file with standard SQL and makes the one-command judge requirement effortless.
- **Rejected LLM / Dumroo.ai inside the query path:** Exact patient counts require deterministic SQL, not model guesses, and the rules forbid API keys in submissions.
- **Rejected heavy 3D / gimmick UI effects & before/after slider:** Removed the draggable split-screen card and skipped distracting animations in favor of a full-width dark-mode clinical dashboard with practical controls (`Overview`, `Query Lab`, `Audit Log`).
- **Rejected adding a raw patient-entry "hospital CRUD" page:** Hackathon rules forbid real patient data and individual record views; kept the platform strictly aggregate-only with synthetic pytest fixtures instead.
- **Added two focused extras:** Session differencing-attack warning guard (flags counts 1–9 apart) and before/after HbA1c risk bands (`<10` masked).
