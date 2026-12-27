from collections import deque
from pathlib import Path
import duckdb
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from pipeline.queries import (
    MIN_CELL_SIZE,
    count_by_diagnosis,
    count_by_drug,
    count_by_lab,
    get_catalog,
    get_summary,
    hba1c_risk_bands,
    research_question,
)

DB_PATH = Path("out/clinical.duckdb")
WEB_DIR = Path("web")

app = FastAPI(title="Mini Clinical Data Platform", version="1.0")
# Recent query counts per client IP for lightweight differencing-attack detection
_QUERY_HISTORY: dict[str, deque] = {}


def _con() -> duckdb.DuckDBPyConnection:
    if not DB_PATH.exists():
        raise HTTPException(status_code=503, detail="Database not found. Run: python run.py --data-dir <folder>")
    return duckdb.connect(str(DB_PATH), read_only=True)


def _attach_diff_warning(request: Request, result: dict) -> dict:
    if result.get("suppressed") or result.get("count") is None:
        return result
    key = request.client.host if request.client else "local"
    hist = _QUERY_HISTORY.setdefault(key, deque(maxlen=15))
    cur_q, cur_n = result["query"], result["count"]

    for prev_q, prev_n in reversed(hist):
        if prev_q == cur_q:
            continue
        diff = abs(cur_n - prev_n)
        if 0 < diff < MIN_CELL_SIZE:
            result["differencing_warning"] = (
                f"Differencing risk: '{cur_q}' ({cur_n}) differs by only {diff} patient(s) "
                f"from recent query '{prev_q}' ({prev_n}). Overlapping cohorts could reveal individuals."
            )
            break
    hist.append((cur_q, cur_n))
    return result


@app.get("/")
def home():
    return FileResponse(WEB_DIR / "index.html")


@app.get("/api/health")
def health():
    return {"status": "ok", "db_ready": DB_PATH.exists()}


@app.get("/api/summary")
def api_summary():
    con = _con()
    try:
        return get_summary(con)
    finally:
        con.close()


@app.get("/api/catalog")
def api_catalog():
    con = _con()
    try:
        return get_catalog(con)
    finally:
        con.close()


@app.get("/api/research-question")
def api_research_question():
    con = _con()
    try:
        return research_question(con)
    finally:
        con.close()


@app.get("/api/hba1c-bands")
def api_hba1c_bands():
    con = _con()
    try:
        return hba1c_risk_bands(con)
    finally:
        con.close()


@app.post("/api/query/reset-history")
def api_reset_history(request: Request):
    key = request.client.host if request.client else "local"
    _QUERY_HISTORY.pop(key, None)
    return {"reset": True}


@app.get("/api/query/diagnosis")
def api_diagnosis(request: Request, code: str = Query(..., description="SNOMED code, e.g. 44054006")):
    con = _con()
    try:
        return _attach_diff_warning(request, count_by_diagnosis(con, code))
    finally:
        con.close()


@app.get("/api/query/drug")
def api_drug(request: Request, name: str = Query(..., description="Generic drug name, e.g. metformin")):
    con = _con()
    try:
        return _attach_diff_warning(request, count_by_drug(con, name))
    finally:
        con.close()


@app.get("/api/query/lab")
def api_lab(
    request: Request,
    code: str = Query(..., description="LOINC code, e.g. 4548-4"),
    op: str = Query(">", description="One of: >, >=, <, <=, ="),
    value: float = Query(..., description="Threshold value, e.g. 5.7"),
):
    con = _con()
    try:
        return _attach_diff_warning(request, count_by_lab(con, code, op, value))
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    finally:
        con.close()


if WEB_DIR.exists():
    app.mount("/static", StaticFiles(directory=str(WEB_DIR)), name="static")