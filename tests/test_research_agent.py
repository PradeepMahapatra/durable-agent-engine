import pytest

from durable_engine.engine import claim_run, execute_run, send_signal, start_workflow
from examples import research_agent


class Crash(BaseException):
    """Stands in for the worker process dying (see test_engine.py)."""


@pytest.fixture
def llm_calls(monkeypatch):
    """Replace the LLM with a fake: it records the step of each call, answers at once, and
    "crashes the worker" during the call of any step put in `crash_during`."""
    calls: list[str] = []
    crash_during: set[str] = set()

    def fake(step, prompt):
        calls.append(step)
        if step in crash_during:
            crash_during.discard(step)
            raise Crash
        return "1. Why\n2. How\n3. What next" if step == "plan" else f"text of {step}"

    monkeypatch.setattr(research_agent, "llm", fake)
    return calls, crash_during


def fetch_run(conn, run_id):
    return conn.execute(
        "SELECT status, result, error FROM workflow_runs WHERE id = %s", (run_id,)
    ).fetchone()


def run_next(conn, worker_id="A"):
    claimed = claim_run(conn, worker_id)
    assert claimed is not None
    execute_run(conn, claimed)


ALL_LLM_STEPS = ["plan", "section-0", "section-1", "section-2", "review"]


def test_agent_waits_for_approval_then_publishes_once(conn, llm_calls):
    calls, _ = llm_calls
    run_id = start_workflow(conn, "research_agent", "durable agents")
    run_next(conn)
    assert fetch_run(conn, run_id)[0] == "waiting"
    assert calls == ALL_LLM_STEPS

    send_signal(conn, run_id, "approve", {"by": "editor"})
    run_next(conn)

    status, result, _ = fetch_run(conn, run_id)
    assert status == "completed"
    assert result["sections"] == ["Why", "How", "What next"]
    assert result["approved_by"] == {"by": "editor"}
    assert calls == ALL_LLM_STEPS  # resuming after the signal made no new LLM call
    published = conn.execute(
        "SELECT count(*) FROM sent_emails WHERE idempotency_key = %s", (f"{run_id}:publish",)
    ).fetchone()[0]
    assert published == 1


def test_crash_mid_run_repeats_no_finished_llm_call(conn, llm_calls):
    calls, crash_during = llm_calls
    crash_during.add("section-1")
    run_id = start_workflow(conn, "research_agent", "durable agents")
    with pytest.raises(Crash):
        run_next(conn, "A")
    conn.execute(  # worker A is dead: let its lease run out instead of waiting 15 s
        "UPDATE workflow_runs SET lease_expires_at = now() - interval '1 second' WHERE id = %s",
        (run_id,),
    )
    run_next(conn, "B")

    assert fetch_run(conn, run_id)[0] == "waiting"
    # plan and section-0 ran once; only the interrupted section-1 was called again.
    assert calls == ["plan", "section-0", "section-1", "section-1", "section-2", "review"]


def test_plan_without_three_titles_is_asked_again(conn, monkeypatch):
    monkeypatch.setattr(research_agent, "llm", lambda step, prompt: "just one line")
    run_id = start_workflow(conn, "research_agent", "durable agents")
    run_next(conn)

    status, _, error = fetch_run(conn, run_id)
    assert status == "pending"  # retried later, with a new LLM call
    assert "expected 3 section titles" in error
    assert conn.execute(
        "SELECT count(*) FROM step_results WHERE run_id = %s", (run_id,)
    ).fetchone() == (0,)


def test_builtin_fake_llm_gives_a_usable_plan(monkeypatch):
    monkeypatch.setenv("FAKE_LLM", "1")
    monkeypatch.setenv("FAKE_LLM_SECONDS", "0")
    assert len(research_agent.plan("durable agents")) == 3


def test_gemini_needs_its_settings(monkeypatch):
    research_agent.gemini.cache_clear()
    monkeypatch.delenv("GEMINI_MODEL", raising=False)
    with pytest.raises(RuntimeError, match="set GEMINI_API_KEY and GEMINI_MODEL"):
        research_agent.gemini()
