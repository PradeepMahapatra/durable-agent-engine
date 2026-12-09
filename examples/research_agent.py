"""Example: a research agent on Gemini, run by the durable engine.

plan -> write 3 sections -> review -> wait for an "approve" signal -> publish (idempotent)

    export GEMINI_API_KEY=... GEMINI_MODEL=gemini-flash-latest   # or FAKE_LLM=1: no key needed
    python -m durable_engine.worker --id w1 --import examples.research_agent
    WORKFLOW_MODULES=examples.research_agent uvicorn durable_engine.api:app --port 8000

    curl -X POST localhost:8000/runs -H 'content-type: application/json' \\
         -d '{"workflow": "research_agent", "input": "Durable execution for AI agents"}'
    curl -X POST localhost:8000/runs/<id>/signals/approve -H 'content-type: application/json' \\
         -d '{"by": "me"}'
"""

import functools
import logging
import os
import re
import time

from google import genai
from google.genai import types

from durable_engine.engine import workflow
from durable_engine.fake_email import send_email

NEWSLETTER = "readers@newsletter.example"

log = logging.getLogger("examples.research_agent")


@functools.cache
def gemini() -> genai.Client:
    """The Gemini client, made on first use: tests and FAKE_LLM never need a key."""
    missing = [name for name in ("GEMINI_API_KEY", "GEMINI_MODEL") if not os.environ.get(name)]
    if missing:
        raise RuntimeError(f"set {' and '.join(missing)}, or FAKE_LLM=1 to use a fake LLM")
    # The SDK itself retries rate limits (429) and overload (503) with exponential backoff.
    # If it still fails, the step raises and the engine retries the whole attempt later (S4).
    retry = types.HttpRetryOptions(attempts=5, http_status_codes=[429, 503])
    return genai.Client(
        api_key=os.environ["GEMINI_API_KEY"], http_options=types.HttpOptions(retry_options=retry)
    )


def fake_llm(prompt: str) -> str:
    """Stand-in for Gemini: takes FAKE_LLM_SECONDS (default 2) like a real call, and answers
    with three lines, so the plan always has three section titles."""
    time.sleep(float(os.environ.get("FAKE_LLM_SECONDS", "2")))
    return "\n".join(f"{n}. Fake point {n}" for n in (1, 2, 3))


def llm(step: str, prompt: str) -> str:
    """One LLM call. Logged, so the crash demo can show which calls really ran."""
    log.info("LLM call for step %s", step)
    if os.environ.get("FAKE_LLM"):
        return fake_llm(prompt)
    response = gemini().models.generate_content(model=os.environ["GEMINI_MODEL"], contents=prompt)
    if not response.text:
        raise RuntimeError(f"Gemini returned no text for step {step}")
    return response.text


def plan(topic: str) -> list[str]:
    """Ask for three section titles. Checked inside the step: a bad answer is not recorded,
    so the retry asks the LLM again instead of replaying the bad answer forever."""
    text = llm(
        "plan",
        f"Plan a short research article about: {topic}\n"
        "Answer with exactly 3 section titles, one per line, and nothing else.",
    )
    # Drop list markers such as "1." or "-" that models like to add.
    titles = [re.sub(r"^\s*(?:[-*]|\d+[.)])\s*", "", line).strip() for line in text.splitlines()]
    titles = [title for title in titles if title]
    if len(titles) < 3:
        raise ValueError(f"expected 3 section titles, got: {text!r}")
    return titles[:3]


@workflow
def research_agent(ctx, topic):
    titles = ctx.step("plan", lambda: plan(topic))

    sections = []
    for i, title in enumerate(titles):  # the key includes the index: unique per section
        text = ctx.step(
            f"section-{i}",
            lambda i=i, title=title: llm(
                f"section-{i}",
                f"Write the section '{title}' of a short article about {topic}. "
                "About 150 words, plain prose, no heading.",
            ),
        )
        sections.append(f"## {title}\n\n{text}")
    draft = "\n\n".join(sections)

    review = ctx.step(
        "review",
        lambda: llm(
            "review",
            f"Review this draft article about {topic}. List the 3 most useful improvements "
            f"as short bullet points.\n\n{draft}",
        ),
    )

    approval = ctx.wait_for_signal("approval", "approve")  # a human reads the draft first

    article = f"# {topic}\n\n{draft}"
    email_id = ctx.step(
        "publish",
        lambda: send_email(NEWSLETTER, topic, article, ctx.idempotency_key("publish")),
    )
    return {
        "title": topic,
        "sections": titles,
        "review": review,
        "approved_by": approval,
        "newsletter_email_id": email_id,
    }
