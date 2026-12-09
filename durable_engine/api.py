"""HTTP API: start runs, look at them, send them signals.

WORKFLOW_MODULES=my_app.workflows uvicorn durable_engine.api:app --port 8000
"""

import importlib
import os
import uuid
from collections.abc import Iterator
from typing import Annotated, Any

import psycopg
from fastapi import Body, Depends, FastAPI, HTTPException
from psycopg.rows import dict_row
from pydantic import BaseModel

from durable_engine.db import connect
from durable_engine.engine import send_signal, start_workflow

# start_workflow accepts only registered workflows, so import the modules that define them.
for module in filter(None, os.environ.get("WORKFLOW_MODULES", "").split(",")):
    importlib.import_module(module.strip())

app = FastAPI(title="durable-agent-engine")


def db() -> Iterator[psycopg.Connection]:
    # shortcut: one connection per request (~20 ms); add psycopg_pool if traffic grows.
    with connect() as conn:
        yield conn


Conn = Annotated[psycopg.Connection, Depends(db)]


class StartRun(BaseModel):
    workflow: str
    input: Any = None


@app.post("/runs", status_code=201)
def create_run(body: StartRun, conn: Conn) -> dict:
    try:
        run_id = start_workflow(conn, body.workflow, body.input)
    except (ValueError, TypeError) as e:  # unknown workflow, or input JSON cannot hold (NaN)
        raise HTTPException(422, str(e)) from e
    return {"id": run_id}


@app.get("/runs/{run_id}")
def get_run(run_id: uuid.UUID, conn: Conn) -> dict:
    cur = conn.cursor(row_factory=dict_row)
    run = cur.execute(
        """
        SELECT id, name, status, attempt, max_attempts, input, result, error, next_run_at,
               created_at, updated_at
        FROM workflow_runs WHERE id = %s
        """,
        (run_id,),
    ).fetchone()
    if run is None:
        raise HTTPException(404, f"run {run_id} not found")
    run["steps"] = cur.execute(
        """
        SELECT step_key AS key, output, created_at FROM step_results
        WHERE run_id = %s ORDER BY created_at, step_key
        """,
        (run_id,),
    ).fetchall()
    return run


@app.post("/runs/{run_id}/signals/{name}", status_code=202)
def post_signal(
    run_id: uuid.UUID, name: str, conn: Conn, payload: Annotated[Any, Body()] = None
) -> dict:
    try:
        delivered = send_signal(conn, run_id, name, payload)
    except LookupError as e:
        raise HTTPException(404, str(e)) from e
    except TypeError as e:
        raise HTTPException(422, str(e)) from e
    if not delivered:
        raise HTTPException(409, f"run {run_id} already has a signal named {name!r}")
    return {"delivered": True}


@app.get("/health")
def health() -> dict:
    try:
        with connect() as conn:
            conn.execute("SELECT 1")
    except psycopg.Error as e:
        raise HTTPException(503, "database unreachable") from e
    return {"status": "ok"}
