#!/usr/bin/env bash
# Crash demo: start the research agent, SIGKILL its worker in the middle of the run, start a
# new worker, and show that the run resumes without repeating the LLM calls that had finished.
#
#   scripts/demo_crash.sh                 # real Gemini: needs GEMINI_API_KEY and GEMINI_MODEL
#   FAKE_LLM=1 scripts/demo_crash.sh      # no key needed: a fake LLM that takes 2 s per call
#
# Needs Docker (for Postgres), curl, and the project installed: pip install -e ".[dev,gemini]"
set -euo pipefail
cd "$(dirname "$0")/.."
if [ -z "${VIRTUAL_ENV:-}" ] && [ -d .venv ]; then source .venv/bin/activate; fi

port=${API_PORT:-8000}
api="http://localhost:$port"
logs=$(mktemp -d)
trap 'kill $(jobs -p) 2>/dev/null || true' EXIT  # stop the API and workers on exit

field() {  # field <python expression on run r>: read the run through the API
  curl -sf "$api/runs/$run" | python -c "import json, sys; r = json.load(sys.stdin); print($1)"
}
wait_for() {  # wait_for <python condition on run r>
  until [ "$(field "$1")" = "True" ]; do sleep 0.5; done
}
llm_calls() {  # the "LLM call for step ..." lines of one worker's log
  grep -o "LLM call for step .*" "$logs/$1.log" | sed "s/^/  $1: /" || true
}

echo "== Postgres, migrations, API, worker-1"
docker compose up -d --wait postgres >/dev/null
python -m durable_engine.migrate
WORKFLOW_MODULES=examples.research_agent uvicorn durable_engine.api:app --port "$port" \
  >"$logs/api.log" 2>&1 &
python -m durable_engine.worker --id worker-1 --import examples.research_agent \
  >"$logs/worker-1.log" 2>&1 &
worker1=$!
until curl -sf "$api/health" >/dev/null; do sleep 0.2; done

run=$(curl -sf -X POST "$api/runs" -H 'content-type: application/json' \
  -d '{"workflow": "research_agent", "input": "Durable execution for AI agents"}' |
  python -c 'import json, sys; print(json.load(sys.stdin)["id"])')
echo "== started run $run"

wait_for 'len(r["steps"]) >= 2'
echo "== finished steps: $(field '[s["key"] for s in r["steps"]]')"
{ kill -9 "$worker1" && wait "$worker1"; } 2>/dev/null || true  # quiet: no "Killed: 9" line
echo "== SIGKILLed worker-1 in the middle of the run"

python -m durable_engine.worker --id worker-2 --import examples.research_agent \
  >"$logs/worker-2.log" 2>&1 &
echo "== started worker-2: it takes over when worker-1's 15 s lease runs out"

wait_for 'r["status"] == "waiting"'
echo "== waiting for approval, finished steps: $(field '[s["key"] for s in r["steps"]]')"
curl -sf -X POST "$api/runs/$run/signals/approve" -H 'content-type: application/json' \
  -d '{"by": "demo"}' >/dev/null
echo "== sent the approve signal"

wait_for 'r["status"] in ("completed", "dead")'
echo "== run $(field 'r["status"]'), attempt $(field 'r["attempt"]'), sections: $(field 'r["result"]["sections"]')"
echo
echo "LLM calls, as logged by each worker:"
llm_calls worker-1
llm_calls worker-2
echo
echo "worker-2 did not call the LLM again for the steps worker-1 had finished. A step that was"
echo "in progress when worker-1 died appears in both logs: it never finished, so it ran again."
