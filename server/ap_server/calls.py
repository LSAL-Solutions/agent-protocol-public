"""Model calls: what each one took, and what they cost at the owner's prices.

A run's trace lists every model call the run made (`traces.py`, `calls`), one entry each, written by a LangChain
callback handler (`Calls.handler`) that rides beside the usage callback on every run:

| Key | What |
|---|---|
| `model` | the model that answered (the response's `model_name`), else the one the call asked for (`ls_model_name`, the invocation's `model`); null when neither says |
| `started_at`, `latency_s` | when the call started, and how long it took, in seconds |
| `input_tokens`, `output_tokens`, `total_tokens` | what the model reported; null when it reports nothing |
| `cache_read`, `reasoning` | prefix-cache hits in the input, and reasoning tokens in the output (both are parts of the two above), where the model reports them |
| `error` | the error that ended the call, else null |

**Cost.** The models are self-hosted, so what a token costs is the owner's to say: `APS_MODEL_PRICES`, JSON,
`{"<model>": {"input": 0.12, "output": 0.60, "cache_read": 0.03}}`, dollars per million tokens (`cache_read` is
optional: without it, cache hits are priced as input). A trace's `cost` adds up its calls at those prices:
`{"usd", "by_model", "unpriced"}`, the models that have no price listed apart. Without prices, `cost` is null.
Model names match exactly, as `usage` keys them.

Counting never fails a call: LangChain keeps a handler's errors out of the run it watches.
"""

import json
import math
import threading
import time
from datetime import UTC, datetime

MILLION = 1_000_000
PRICE_KEYS = ("input", "output", "cache_read")
CUT = 500  # characters kept of a call's error


class Calls:
    """The model calls of one run, as its callback handler sees them."""

    def __init__(self):
        self.calls = []
        self._open = {}  # LangChain's run id of a call that has started -> (model asked for, started_at, clock)
        self._lock = threading.Lock()

    def started(self, run_id, model):
        with self._lock:
            self._open[run_id] = (model, datetime.now(UTC).isoformat(), time.perf_counter())

    def ended(self, run_id, model=None, tokens=None, error=None):
        """A call ends, with the model that answered (when it says), its tokens (`tokens(response)`), or its error."""
        with self._lock:
            asked, at, began = self._open.pop(run_id, (None, datetime.now(UTC).isoformat(), time.perf_counter()))
            tokens = tokens or {}
            self.calls.append(
                {
                    "model": model or asked,
                    "started_at": at,
                    "latency_s": round(time.perf_counter() - began, 3),
                    "input_tokens": tokens.get("input_tokens"),
                    "output_tokens": tokens.get("output_tokens"),
                    "total_tokens": tokens.get("total_tokens"),
                    "cache_read": tokens.get("cache_read"),
                    "reasoning": tokens.get("reasoning"),
                    "error": None if error is None else f"{type(error).__name__}: {error}"[:CUT],
                }
            )

    def view(self):
        """The calls, in the order they started."""
        with self._lock:
            return sorted(self.calls, key=lambda c: c["started_at"])

    def handler(self):
        """A LangChain callback handler that records each model call, chat or not, into these `calls`, keyed by
        LangChain's run id for the call. It runs inline: it only does arithmetic, and a call's start is seen before
        its end."""
        from langchain_core.callbacks import BaseCallbackHandler

        calls = self

        class ModelCalls(BaseCallbackHandler):
            run_inline = True

            def on_chat_model_start(self, serialized, messages, *, run_id, metadata=None, **kwargs):
                calls.started(run_id, asked(metadata, kwargs.get("invocation_params")))

            def on_llm_start(self, serialized, prompts, *, run_id, metadata=None, **kwargs):
                calls.started(run_id, asked(metadata, kwargs.get("invocation_params")))

            def on_llm_end(self, response, *, run_id, **kwargs):
                calls.ended(run_id, answered(response), tokens(response))

            def on_llm_error(self, error, *, run_id, **kwargs):
                calls.ended(run_id, error=error)

        return ModelCalls()


def asked(metadata, params):
    """The model a call asks for: its metadata's `ls_model_name`, else its invocation's `model` or `model_name`."""
    metadata, params = metadata or {}, params or {}
    for found in (metadata.get("ls_model_name"), params.get("model"), params.get("model_name")):
        if isinstance(found, str) and found:
            return found
    return None


def messages(response):
    """The messages a model's response holds (a chat model's generations carry one each)."""
    return [m for group in response.generations for g in group if (m := getattr(g, "message", None)) is not None]


def answered(response):
    """The model that answered, as its messages' response metadata names it, else the response's `llm_output`."""
    for message in messages(response):
        metadata = getattr(message, "response_metadata", None) or {}
        for key in ("model_name", "model"):
            if isinstance(metadata.get(key), str) and metadata[key]:
                return metadata[key]
    named = (getattr(response, "llm_output", None) or {}).get("model_name")
    return named if isinstance(named, str) and named else None


def tokens(response):
    """A response's tokens, added up over its messages' `usage_metadata`: input, output, total, `cache_read` and
    `reasoning`. A count the model doesn't report is missing; no usage at all is `{}`."""
    found = [u for m in messages(response) if isinstance(u := getattr(m, "usage_metadata", None), dict)]

    def added(get):
        counts = [n for u in found if isinstance(n := get(u), int) and not isinstance(n, bool)]
        return sum(counts) if counts else None

    summed = {
        "input_tokens": added(lambda u: u.get("input_tokens")),
        "output_tokens": added(lambda u: u.get("output_tokens")),
        "total_tokens": added(lambda u: u.get("total_tokens")),
        "cache_read": added(lambda u: (u.get("input_token_details") or {}).get("cache_read")),
        "reasoning": added(lambda u: (u.get("output_token_details") or {}).get("reasoning")),
    }
    return {k: v for k, v in summed.items() if v is not None}


# ---- what it cost ----


def prices(text):
    """The owner's prices (`APS_MODEL_PRICES`): `{model: {"input", "output", "cache_read"?}}` in dollars per million
    tokens, as floats. Empty when unset. Anything else is a `ValueError` or `TypeError` saying what is wrong."""
    if not text or not text.strip():
        return {}
    found = json.loads(text)
    if not isinstance(found, dict):
        raise TypeError('APS_MODEL_PRICES is a JSON object: {"<model>": {"input": 0.12, "output": 0.6}}')
    out = {}
    for model, price in found.items():
        if not isinstance(price, dict) or not {"input", "output"} <= set(price) or set(price) - set(PRICE_KEYS):
            raise ValueError(f'{model}: a price is {{"input": ..., "output": ..., "cache_read": ...}}, dollars per '
                             f"million tokens (cache_read is optional)")
        for key, value in price.items():
            if isinstance(value, bool) or not isinstance(value, int | float) or not math.isfinite(value) or value < 0:
                raise ValueError(f"{model}: {key} is a number, not below 0")
        out[model] = {k: float(v) for k, v in price.items()}
    return out


def dollars(call, price):
    """What one call cost at `price`. Cache hits are part of the input: priced at `cache_read` when the price has one."""
    sent, said = call.get("input_tokens") or 0, call.get("output_tokens") or 0
    cached = min(call.get("cache_read") or 0, sent)
    if "cache_read" in price:
        sent_cost = (sent - cached) * price["input"] + cached * price["cache_read"]
    else:
        sent_cost = sent * price["input"]
    return (sent_cost + said * price["output"]) / MILLION


def cost(calls, priced):
    """`{"usd", "by_model", "unpriced"}` for a run's `calls` at `priced` (`prices`); None without prices. A model
    with no price is named in `unpriced` and adds nothing."""
    if not priced:
        return None
    by_model, unpriced = {}, set()
    for call in calls:
        model = call["model"] or "unknown"
        if call["model"] in priced:
            by_model[model] = by_model.get(model, 0.0) + dollars(call, priced[call["model"]])
        else:
            unpriced.add(model)
    return {
        "usd": round(sum(by_model.values()), 6),
        "by_model": {m: round(v, 6) for m, v in sorted(by_model.items())},
        "unpriced": sorted(unpriced),
    }
