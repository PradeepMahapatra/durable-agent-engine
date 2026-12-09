import uuid

from fastapi.testclient import TestClient

from durable_engine import db
from durable_engine.api import app
from durable_engine.engine import claim_run, execute_run, workflow

client = TestClient(app)


@workflow
def api_echo(ctx, x):
    doubled = ctx.step("double", lambda: x * 2)
    go = ctx.wait_for_signal("go", "go")
    return {"doubled": doubled, "go": go}


def run_next(conn):
    execute_run(conn, claim_run(conn, "api-test"))


def test_health(monkeypatch):
    assert client.get("/health").json() == {"status": "ok"}

    monkeypatch.setattr(db, "DATABASE_URL", "postgresql://nobody@localhost:1/none")
    assert client.get("/health").status_code == 503


def test_start_run(conn):
    response = client.post("/runs", json={"workflow": "api_echo", "input": 21})
    assert response.status_code == 201
    run_id = response.json()["id"]
    assert conn.execute("SELECT status FROM workflow_runs WHERE id = %s", (run_id,)).fetchone() == (
        "pending",
    )

    unknown = client.post("/runs", json={"workflow": "no_such_workflow", "input": 1})
    assert unknown.status_code == 422
    assert "unknown workflow" in unknown.json()["detail"]


def test_get_run_and_send_signal(conn):
    run_id = client.post("/runs", json={"workflow": "api_echo", "input": 21}).json()["id"]
    run_next(conn)  # step "double" done, then waits for "go"

    run = client.get(f"/runs/{run_id}").json()
    assert run["status"] == "waiting"
    assert [(s["key"], s["output"]) for s in run["steps"]] == [("double", 42)]

    assert client.post(f"/runs/{run_id}/signals/go", json={"ok": True}).status_code == 202
    assert client.post(f"/runs/{run_id}/signals/go", json={"ok": False}).status_code == 409
    run_next(conn)

    run = client.get(f"/runs/{run_id}").json()
    assert run["status"] == "completed"
    assert run["result"] == {"doubled": 42, "go": {"ok": True}}
    assert [s["key"] for s in run["steps"]] == ["double", "go"]


def test_missing_and_malformed_ids(conn):
    missing = uuid.uuid4()
    assert client.get(f"/runs/{missing}").status_code == 404
    assert client.post(f"/runs/{missing}/signals/go").status_code == 404
    assert client.get("/runs/not-a-uuid").status_code == 422
