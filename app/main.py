from pathlib import Path

import psycopg2
from fastapi import FastAPI
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles

from app.routers import overview, risk

app = FastAPI(title="Return Risk Guard", docs_url=None, redoc_url=None)


@app.exception_handler(psycopg2.Error)
async def unavailable(request, exc):
    return JSONResponse({"detail": "Warehouse unavailable"}, 503)


app.include_router(overview.router)
app.include_router(risk.router)
app.mount("/", StaticFiles(directory=Path(__file__).parent / "static", html=True), name="static")
