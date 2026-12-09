"""A person's decisions, as LangSmith feedback on the trace that asked.

When a run resumes a thread's interrupt, its trace says what each person decided (`traces.answers`). If LangSmith
tracing is on and its key is set, the server also posts each decision to LangSmith, one feedback per decision, so
the traces that stopped for a person carry how it went and an eval can read it:

| Feedback | What |
|---|---|
| `key` | `human_decision` |
| `value`, `score` | the decision's type (`approve`, `edit`, `reject`, `respond`), and 1.0 for `approve`, 0.0 for the rest |
| `comment` | the tool call's name |
| run | the run that stopped for the person: its id is its LangSmith trace's (`aps_run_id`), else the run that resumed |

It is posted on its own, on threads of its own, after the run has ended, and never touches the run: a LangSmith that is
off, down or has no plan (every call answers 403) is logged and nothing else. It is on when `LANGSMITH_API_KEY` is set
and `LANGSMITH_TRACING` (or `LANGCHAIN_TRACING_V2`) is true; `APS_FEEDBACK=0` turns it off. The `langsmith` package is
imported when the first one is posted: the server's image has it from the harness's platform image.
"""

import functools
import logging
import os

log = logging.getLogger(__name__)

KEY = "human_decision"
TRUE = ("1", "true", "yes", "on")


def enabled(env=None):
    """Whether decisions are posted: a LangSmith key, LangSmith tracing on, and `APS_FEEDBACK` not `0`."""
    env = os.environ if env is None else env
    tracing = any(str(env.get(name, "")).strip().lower() in TRUE for name in ("LANGSMITH_TRACING", "LANGCHAIN_TRACING_V2"))
    return env.get("APS_FEEDBACK", "1") != "0" and bool(env.get("LANGSMITH_API_KEY")) and tracing


@functools.cache
def client():
    """LangSmith's client, made once, with short timeouts and no background tracing thread."""
    from langsmith import Client

    return Client(auto_batch_tracing=False, timeout_ms=(5_000, 15_000))


def post(answers, run_id, *, langsmith=None):
    """Post one feedback for each decision in `answers` (`traces.answers`): on its `asked_run_id`, else on `run_id`.
    Goes on past a decision that fails, and raises nothing: the failures are logged, once."""
    sent, failed = 0, []
    for answer in answers:
        decision = answer.get("decision")
        kind = decision.get("type") if isinstance(decision, dict) else None
        if not isinstance(kind, str):
            continue  # an answer that isn't LangChain's decision (no tool to comment on)
        try:
            (langsmith or client()).create_feedback(
                run_id=answer.get("asked_run_id") or run_id,
                key=KEY,
                value=kind,
                score=1.0 if kind == "approve" else 0.0,
                comment=answer.get("tool"),
                stop_after_attempt=2,
            )
            sent += 1
        except Exception as exc:  # noqa: BLE001 - LangSmith is off, down or has no plan: the run is none of its business
            failed.append(f"{type(exc).__name__}: {exc}"[:200])
    if failed:
        log.warning("run %s: %d of %d decisions not posted to LangSmith: %s", run_id, len(failed), sent + len(failed), failed[0])
    return sent
