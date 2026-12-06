"""Thin chat client for local Ollama and OpenRouter (OpenAI-compatible)."""
from __future__ import annotations

import http.client
import json
import os
import ssl
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

from . import bedrock

from .config import (
    DEFAULT_HOST,
    DEFAULT_OPENROUTER_MODEL,
    OPENROUTER_BASE_URL,
)

_SKI_ENV_LOADED = False


def ensure_ski_env() -> None:
    """Pull OPENROUTER_API_KEY / JINA_API_KEY from ~/.config/ski/openrouter.env if unset."""
    global _SKI_ENV_LOADED
    if _SKI_ENV_LOADED:
        return
    _SKI_ENV_LOADED = True
    candidates = [
        Path.home() / ".config" / "ski" / "openrouter.env",
        Path("/home/lola/.config/ski/openrouter.env"),
    ]
    wanted = ("OPENROUTER_API_KEY", "JINA_API_KEY")
    for path in candidates:
        try:
            if not path.is_file():
                continue
            for line in path.read_text(encoding="utf-8").splitlines():
                line = line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                name, value = line.split("=", 1)
                name = name.strip()
                if name not in wanted:
                    continue
                if (os.environ.get(name) or "").strip():
                    continue
                value = value.strip().strip("'").strip('"')
                if value:
                    os.environ[name] = value
            break
        except OSError:
            continue


def ollama_base_url(raw: str | None) -> str:
    host = (raw or os.environ.get("OLLAMA_HOST") or DEFAULT_HOST).strip().rstrip("/")
    if "://" not in host:
        host = "http://" + host
    return host


def openrouter_api_key() -> str:
    ensure_ski_env()
    return (os.environ.get("OPENROUTER_API_KEY") or "").strip()


def uses_openrouter(*, base_url: str | None = None, model: str | None = None, provider: str | None = None) -> bool:
    """True when this call should hit OpenRouter instead of local Ollama."""
    forced = (provider or os.environ.get("LLM_PROVIDER") or "").strip().lower()
    if forced in {"openrouter", "or"}:
        return True
    if forced in {"ollama", "local"}:
        return False
    url = (base_url or "").lower()
    if "openrouter.ai" in url:
        return True
    tag = (model or "").strip()
    # OpenRouter slugs look like "qwen/qwen3.6-35b-a3b"; Ollama tags are "llama3.1:8b".
    if "/" in tag and ":" not in tag.split("/", 1)[0]:
        return True
    return False


def resolve_chat_base_url(
    raw_host: str | None,
    *,
    model: str | None = None,
    provider: str | None = None,
) -> str:
    if uses_openrouter(base_url=raw_host, model=model, provider=provider):
        host = (raw_host or "").strip().rstrip("/")
        if host and "openrouter.ai" in host.lower():
            return host
        return OPENROUTER_BASE_URL
    return ollama_base_url(raw_host)


def _post(
    url: str,
    data: bytes,
    timeout: float,
    headers: dict[str, str] | None = None,
) -> tuple[int, str]:
    """POST with a deadline. Closing the socket unblocks a read the OS timeout missed."""
    parsed = urllib.parse.urlparse(url)
    holder: dict[str, http.client.HTTPConnection] = {}
    box: dict[str, Any] = {}
    req_headers = {"Content-Type": "application/json"}
    if headers:
        req_headers.update(headers)

    def run() -> None:
        if parsed.scheme == "https":
            conn: http.client.HTTPConnection = http.client.HTTPSConnection(
                parsed.hostname,
                parsed.port or 443,
                timeout=timeout,
                context=ssl.create_default_context(),
            )
        else:
            conn = http.client.HTTPConnection(parsed.hostname, parsed.port or 80, timeout=timeout)
        holder["conn"] = conn
        try:
            path = parsed.path or "/"
            if parsed.query:
                path = f"{path}?{parsed.query}"
            conn.request("POST", path, body=data, headers=req_headers)
            resp = conn.getresponse()
            raw = resp.read()
            box["status"] = resp.status
            box["body"] = raw.decode("utf-8", errors="replace")
        except Exception as exc:
            box["error"] = exc
        finally:
            conn.close()

    worker = threading.Thread(target=run, daemon=True)
    worker.start()
    worker.join(timeout + 15)
    if worker.is_alive():
        conn = holder.get("conn")
        if conn is not None:
            conn.close()
        raise TimeoutError(f"LLM at {parsed.hostname} did not answer within {timeout:.0f}s")
    if "error" in box:
        raise box["error"]
    return int(box.get("status") or 0), str(box.get("body") or "")


def _wait_until_up(base_url: str, timeout: float) -> None:
    """Give a restarted Ollama a minute to answer /api/tags before the next prompt."""
    if uses_openrouter(base_url=base_url):
        return
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            list_models(base_url, timeout=5)
            return
        except (SystemExit, OSError, TimeoutError):
            time.sleep(5)


def _num_predict(tier: str) -> int:
    """About four characters per token, plus room for the model to finish a sentence."""
    return max(700, min(4096, bedrock.copy_goal_for_tier(tier).characters[1] // 2))


# Free OpenRouter models share a 20 req/min account cap. Stay under it.
_OPENROUTER_CALL_TIMES: list[float] = []
_OPENROUTER_RPM_LOCK = threading.Lock()


class OpenRouterDailyCapError(RuntimeError):
    """Free-tier daily call budget exhausted. Callers must stop the batch, not retry."""


def _openrouter_rpm_limit(model: str) -> int | None:
    """Requests per minute to stay under. None means do not throttle."""
    raw = (os.environ.get("OPENROUTER_RPM") or "").strip()
    if raw:
        return max(1, int(raw))
    if ":free" in (model or "").lower():
        return 18  # under the free-tier 20/min cap
    return None


def _wait_openrouter_slot(model: str) -> None:
    """Block until this call fits inside the rolling 60s window."""
    limit = _openrouter_rpm_limit(model)
    if not limit:
        return
    with _OPENROUTER_RPM_LOCK:
        now = time.time()
        cutoff = now - 60.0
        while _OPENROUTER_CALL_TIMES and _OPENROUTER_CALL_TIMES[0] < cutoff:
            _OPENROUTER_CALL_TIMES.pop(0)
        if len(_OPENROUTER_CALL_TIMES) >= limit:
            sleep_for = 60.0 - (now - _OPENROUTER_CALL_TIMES[0]) + 0.05
            if sleep_for > 0:
                print(
                    f"    openrouter throttle: waiting {sleep_for:.1f}s "
                    f"({limit}/min for {model})",
                    file=sys.stderr,
                    flush=True,
                )
                time.sleep(sleep_for)
            now = time.time()
            cutoff = now - 60.0
            while _OPENROUTER_CALL_TIMES and _OPENROUTER_CALL_TIMES[0] < cutoff:
                _OPENROUTER_CALL_TIMES.pop(0)
        _OPENROUTER_CALL_TIMES.append(time.time())


def _openrouter_chat(
    *,
    base_url: str,
    model: str,
    system_text: str,
    user_text: str,
    temperature: float,
    num_predict: int,
    timeout: float,
    json_format: bool = False,
) -> str:
    key = openrouter_api_key()
    if not key:
        raise RuntimeError(
            "OPENROUTER_API_KEY is not set. "
            "In PowerShell: $env:OPENROUTER_API_KEY = 'sk-or-v1-...'"
        )
    body: dict[str, Any] = {
        "model": model or DEFAULT_OPENROUTER_MODEL,
        "messages": [
            {"role": "system", "content": system_text},
            {"role": "user", "content": user_text},
        ],
        "temperature": temperature,
        "max_tokens": max(16, int(num_predict)),
        # Thinking tokens are billed as output and can empty the reply budget.
        "reasoning": {"effort": "none"},
    }
    if json_format:
        body["response_format"] = {"type": "json_object"}
    data = json.dumps(body).encode("utf-8")
    headers = {
        "Authorization": f"Bearer {key}",
        "HTTP-Referer": "https://globalskiatlas.local",
        "X-Title": "Global Ski Atlas resort_copy",
    }
    endpoint = base_url.rstrip("/") + "/chat/completions"
    last_error: Exception | None = None
    for attempt in range(3):
        try:
            _wait_openrouter_slot(model)
            status, raw_body = _post(endpoint, data, timeout, headers=headers)
            if status >= 400:
                raise RuntimeError(f"OpenRouter {status}: {raw_body[:500]}")
            payload = json.loads(raw_body)
            if payload.get("error"):
                raise RuntimeError(f"OpenRouter error: {payload['error']}")
            choices = payload.get("choices") or []
            if not choices:
                raise RuntimeError(f"OpenRouter returned no choices: {raw_body[:400]}")
            message = choices[0].get("message") or {}
            text = message.get("content") or ""
            if isinstance(text, list):
                text = "".join(
                    part.get("text", "") if isinstance(part, dict) else str(part) for part in text
                )
            if not str(text).strip():
                raise RuntimeError("OpenRouter returned an empty reply")
            return str(text).strip()
        except (TimeoutError, json.JSONDecodeError, OSError, RuntimeError) as e:
            last_error = e
            msg = str(e).lower()
            raw = str(e)
            if attempt == 2 or isinstance(e, TimeoutError) or "invalid api key" in msg or "management key" in msg:
                break
            # Daily free-model cap never recovers mid-run. Stop the whole job, not just retries.
            if "free-models-per-day" in msg or "free_tier_daily" in msg or (
                "429" in msg and "remaining\": \"0\"" in raw.replace(" ", "")
            ):
                print(
                    "    openrouter daily free cap hit; aborting batch (retries never recover)",
                    file=sys.stderr,
                    flush=True,
                )
                raise OpenRouterDailyCapError(
                    f"OpenRouter daily free cap exhausted: {raw[:400]}"
                ) from e
            # Short RPM bumps: one quick wait only. Vermont log: rate-limit retries → 0 successes.
            if "429" in msg or "rate-limited" in msg or "rate limit" in msg:
                if attempt >= 1:
                    break
                wait = 20
                print(
                    f"    openrouter rate-limited; waiting {wait}s then one retry",
                    file=sys.stderr,
                    flush=True,
                )
                time.sleep(wait)
                continue
            print(
                f"    openrouter failed ({e}); retry {attempt + 2}/3",
                file=sys.stderr,
                flush=True,
            )
            time.sleep(2 * (attempt + 1))
    if isinstance(last_error, OpenRouterDailyCapError):
        raise last_error
    raise RuntimeError(f"OpenRouter call failed ({last_error}).") from last_error


def _ollama_chat(
    *,
    base_url: str,
    model: str,
    system_text: str,
    user_text: str,
    temperature: float,
    num_predict: int,
    num_ctx: int,
    timeout: float,
    json_format: bool = False,
) -> str:
    body: dict[str, Any] = {
        "model": model,
        "messages": [
            {"role": "system", "content": system_text},
            {"role": "user", "content": user_text},
        ],
        "stream": False,
        "keep_alive": "30m",
        "options": {
            "temperature": temperature,
            "num_predict": num_predict,
            "num_ctx": num_ctx,
        },
    }
    if json_format:
        body["format"] = "json"
    data = json.dumps(body).encode("utf-8")
    last_error: Exception | None = None
    for attempt in range(3):
        try:
            status, raw_body = _post(base_url + "/api/chat", data, timeout)
            if status >= 400:
                raise RuntimeError(f"Ollama {status} from {base_url}: {raw_body[:500]}")
            payload = json.loads(raw_body)
            message = payload.get("message") or {}
            text = message.get("content") or ""
            if not text.strip():
                err = payload.get("error") or "empty reply"
                raise RuntimeError(f"Ollama returned no text: {err}")
            return text.strip()
        except (TimeoutError, json.JSONDecodeError, OSError, RuntimeError) as e:
            last_error = e
            # A timeout already used the whole deadline. Repeating it waits the same
            # length again and still returns nothing. Connection drops are worth a retry.
            # A looping model ("token repeat limit") will loop again on the same prompt.
            msg = str(e).lower()
            if attempt == 2 or isinstance(e, TimeoutError) or "repeat limit" in msg or "prediction aborted" in msg:
                break
            print(
                f"    ollama connection failed ({e}); retry {attempt + 2}/3",
                file=sys.stderr,
                flush=True,
            )
            _wait_until_up(base_url, timeout=min(60.0, timeout))
            time.sleep(8 * (attempt + 1))
    raise RuntimeError(
        f"Cannot reach Ollama at {base_url} ({last_error}). "
        "The box closed the connection or returned an empty reply."
    ) from last_error


def ollama_chat(
    *,
    base_url: str,
    model: str,
    system_text: str,
    user_text: str,
    temperature: float,
    num_predict: int,
    num_ctx: int,
    timeout: float,
    json_format: bool = False,
    provider: str | None = None,
) -> str:
    if uses_openrouter(base_url=base_url, model=model, provider=provider):
        return _openrouter_chat(
            base_url=base_url,
            model=model,
            system_text=system_text,
            user_text=user_text,
            temperature=temperature,
            num_predict=num_predict,
            timeout=timeout,
            json_format=json_format,
        )
    return _ollama_chat(
        base_url=base_url,
        model=model,
        system_text=system_text,
        user_text=user_text,
        temperature=temperature,
        num_predict=num_predict,
        num_ctx=num_ctx,
        timeout=timeout,
        json_format=json_format,
    )


def list_models(base_url: str, timeout: float = 8.0, provider: str | None = None) -> list[str]:
    if uses_openrouter(base_url=base_url, provider=provider):
        key = openrouter_api_key()
        if not key:
            raise SystemExit("OPENROUTER_API_KEY is not set.")
        req = urllib.request.Request(
            base_url.rstrip("/") + "/models",
            method="GET",
            headers={"Authorization": f"Bearer {key}"},
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                payload = json.loads(resp.read().decode("utf-8", errors="replace"))
        except urllib.error.URLError as e:
            raise SystemExit(f"Cannot reach OpenRouter ({e.reason}).") from e
        rows = payload.get("data") or payload.get("models") or []
        names = [str(m.get("id") or m.get("name") or "") for m in rows]
        return sorted(n for n in names if n)

    req = urllib.request.Request(base_url + "/api/tags", method="GET")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            payload = json.loads(resp.read().decode("utf-8", errors="replace"))
    except urllib.error.URLError as e:
        raise SystemExit(f"Cannot reach Ollama at {base_url} ({e.reason}).") from e
    return [str(m.get("name")) for m in payload.get("models") or [] if m.get("name")]


class OllamaJsonError(RuntimeError):
    """A model reply was not valid JSON after one repair attempt."""

    def __init__(self, message: str, raw: str) -> None:
        super().__init__(message)
        self.raw = raw


def _parse_json_loose(raw: str) -> dict[str, Any]:
    s = bedrock._strip_json_fence(raw)
    try:
        return json.loads(s)
    except json.JSONDecodeError:
        start = s.find("{")
        end = s.rfind("}")
        if start >= 0 and end > start:
            return json.loads(s[start : end + 1])
        raise


def _chat_json(
    *,
    base_url: str,
    model: str,
    system_text: str,
    user_text: str,
    temperature: float,
    num_predict: int,
    num_ctx: int,
    timeout: float,
    json_format: bool = True,
    provider: str | None = None,
) -> dict[str, Any]:
    """Call the model in JSON mode, then one repair pass. Log the raw reply on failure."""

    def _once(system: str, user: str, temp: float) -> str:
        return ollama_chat(
            base_url=base_url,
            model=model,
            system_text=system,
            user_text=user,
            temperature=temp,
            num_predict=num_predict,
            num_ctx=num_ctx,
            timeout=timeout,
            json_format=json_format,
            provider=provider,
        )

    raw = _once(system_text, user_text, temperature)
    try:
        return _parse_json_loose(raw)
    except json.JSONDecodeError as first_error:
        print(
            f"    json parse failed ({first_error}); raw follows\n{raw[:2000]}",
            file=sys.stderr,
            flush=True,
        )
        repair_user = (
            user_text
            + "\n\nThe previous reply was not valid JSON. Repair it. "
            + "Return one JSON object and nothing else.\nBROKEN:\n"
            + raw[:4000]
        )
        repaired = _once(system_text + " Return only a JSON object.", repair_user, 0.0)
        try:
            return _parse_json_loose(repaired)
        except json.JSONDecodeError as second_error:
            print(
                f"    json repair failed ({second_error}); raw follows\n{repaired[:2000]}",
                file=sys.stderr,
                flush=True,
            )
            raise OllamaJsonError(
                f"Ollama JSON parse failed after repair: {second_error}",
                repaired,
            ) from second_error


def unload_model(base_url: str, model: str, provider: str | None = None) -> None:
    if uses_openrouter(base_url=base_url, model=model, provider=provider):
        return
    body = json.dumps({"model": model, "keep_alive": 0, "prompt": ""}).encode("utf-8")
    request = urllib.request.Request(
        base_url.rstrip("/") + "/api/generate",
        data=body,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(request, timeout=30):
            pass
    except Exception as exc:
        print(f"unload {model}: {exc}", file=sys.stderr)
