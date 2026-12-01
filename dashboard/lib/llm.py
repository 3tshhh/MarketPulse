"""
OpenAI-compatible LLM client (default: Groq free tier with OpenAI's open-weight gpt-oss models).

Swappable by config only:
  LLM_BASE_URL        default https://api.groq.com/openai/v1
  LLM_API_KEY         or GROQ_API_KEY
  LLM_SQL_MODEL       default openai/gpt-oss-120b   (hard part: writing Hive SQL)
  LLM_SUMMARY_MODEL   default openai/gpt-oss-20b    (easy part: explaining rows)

Groq free tier per model (BUILD_LOG 6.1): 30 req/min, 1K req/day, 8K tokens/min, 200K tokens/day.
Two different models = two separate budgets. A local token meter keeps each model under its
per-minute budget, and a 429 from the API is turned into a clear "busy, retry in N s" error.
"""
import json
import os
import re
import threading
import time
from collections import deque

from openai import APIStatusError, BadRequestError, OpenAI, RateLimitError

BASE_URL = os.getenv("LLM_BASE_URL", "https://api.groq.com/openai/v1")
API_KEY = os.getenv("LLM_API_KEY") or os.getenv("GROQ_API_KEY") or ""
SQL_MODEL = os.getenv("LLM_SQL_MODEL", "openai/gpt-oss-120b")
SUMMARY_MODEL = os.getenv("LLM_SUMMARY_MODEL", "openai/gpt-oss-20b")
TPM_BUDGET = int(os.getenv("LLM_TPM_BUDGET", "7000"))   # stay under the 8K/min free limit


class Busy(Exception):
    """The provider (or our own meter) says: wait `retry_after` seconds."""

    def __init__(self, retry_after, msg):
        super().__init__(msg)
        self.retry_after = retry_after


class LLM:
    def __init__(self):
        self.client = OpenAI(base_url=BASE_URL, api_key=API_KEY or "missing", timeout=60, max_retries=0)
        self.lock = threading.Lock()
        self.used = {}            # model -> deque[(time, tokens)]
        self.json_mode = {}       # model -> bool (falls back if the provider rejects response_format)
        self.totals = {"calls": 0, "tokens": 0}

    @property
    def configured(self):
        return bool(API_KEY)

    def _minute_tokens(self, model):
        q = self.used.setdefault(model, deque())
        while q and time.time() - q[0][0] > 60:
            q.popleft()
        return sum(t for _, t in q), (60 - (time.time() - q[0][0])) if q else 0

    def chat(self, model, system, user, max_tokens=1200, want_json=False, est_tokens=2500):
        """Returns (text, usage_dict, seconds)."""
        if not self.configured:
            raise RuntimeError("No LLM API key: set GROQ_API_KEY in .env and recreate the streamlit container.")
        with self.lock:
            used, wait = self._minute_tokens(model)
            if used + est_tokens > TPM_BUDGET:
                raise Busy(max(1, int(wait) + 1), f"Token budget for {model} used up for this minute")
        kwargs = dict(model=model, max_tokens=max_tokens, temperature=0,
                      messages=[{"role": "system", "content": system}, {"role": "user", "content": user}],
                      extra_body={"reasoning_effort": "low"})
        if want_json and self.json_mode.get(model, True):
            kwargs["response_format"] = {"type": "json_object"}
        t0 = time.time()
        try:
            r = self.client.chat.completions.create(**kwargs)
        except BadRequestError:
            if "response_format" not in kwargs:
                raise
            self.json_mode[model] = False          # provider/model without JSON mode: plain text + parsing
            kwargs.pop("response_format")
            r = self.client.chat.completions.create(**kwargs)
        except RateLimitError as e:
            ra = e.response.headers.get("retry-after") if e.response is not None else None
            raise Busy(int(float(ra)) + 1 if ra else 20, "The AI provider is rate-limiting us") from e
        except APIStatusError as e:
            raise RuntimeError(f"LLM error {e.status_code}: {str(e)[:300]}") from e
        secs = time.time() - t0
        u = r.usage
        usage = {"model": model, "prompt": getattr(u, "prompt_tokens", 0), "completion": getattr(u, "completion_tokens", 0)}
        usage["total"] = usage["prompt"] + usage["completion"]
        with self.lock:
            self.used.setdefault(model, deque()).append((time.time(), usage["total"]))
            self.totals["calls"] += 1
            self.totals["tokens"] += usage["total"]
        return (r.choices[0].message.content or "").strip(), usage, secs


def parse_json(text):
    """Tolerant JSON extraction: plain JSON, ```json fences, or the first {...} block."""
    try:
        return json.loads(text)
    except ValueError:
        pass
    m = re.search(r"\{.*\}", text, re.S)
    if m:
        try:
            return json.loads(m.group(0))
        except ValueError:
            pass
    m = re.search(r"```(?:sql)?\s*(.*?)```", text, re.S | re.I)
    if m:
        return {"sql": m.group(1).strip(), "note": ""}
    return {"sql": None, "note": "Could not read the model's answer."}
