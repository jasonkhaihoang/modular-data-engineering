#!/usr/bin/env python3
"""promptfoo exec provider for the grill-chunks live eval suite.

promptfoo's `exec:` provider invokes this script as:

    python3 provider.py <prompt> <options-json> <context-json>

Only the rendered prompt (argv[1]) is sent to the model; the options/context
JSON promptfoo also passes (which carries eval metadata) is deliberately
ignored. The script prints the model reply to stdout. Credentials come from the
repo-root `.env` file or the same names already in the environment:

    LLM_API_KEY     bearer token
    LLM_API_URL     chat-completions URL, or a /v1 base
    LLM_MODEL       model id
    LLM_MAX_TOKENS  optional, default 4096

No secret is ever printed: missing credentials fail naming only the absent keys.
"""
from __future__ import annotations

import json
import os
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[4]


def _read_dotenv(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    if not path.is_file():
        return values
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip().strip('"').strip("'")
        if key:
            values[key] = value
    return values


def _config() -> dict[str, str]:
    env_file = _read_dotenv(REPO_ROOT / ".env")

    def get(key: str, default: str = "") -> str:
        return os.environ.get(key) or env_file.get(key) or default

    return {
        "api_key": get("LLM_API_KEY"),
        "api_url": get("LLM_API_URL"),
        "model": get("LLM_MODEL"),
        "max_tokens": get("LLM_MAX_TOKENS", "4096"),
    }


def _endpoint(api_url: str) -> str:
    url = api_url.strip().rstrip("/")
    if not url.endswith("/chat/completions"):
        url += "/chat/completions"
    return url


def _complete(prompt: str) -> str:
    cfg = _config()
    names = {
        "api_key": "LLM_API_KEY",
        "api_url": "LLM_API_URL",
        "model": "LLM_MODEL",
    }
    missing = [names[key] for key in ("api_key", "api_url", "model") if not cfg[key]]
    if missing:
        raise SystemExit(
            "provider.py: missing " + ", ".join(missing) + "; set them in the repo-root "
            ".env or the environment (see evals/README.md)"
        )

    payload = {
        "model": cfg["model"],
        "messages": [{"role": "user", "content": prompt}],
        "max_tokens": int(cfg["max_tokens"]),
    }
    body = json.dumps(payload).encode("utf-8")
    url = _endpoint(cfg["api_url"])
    headers = {
        "Content-Type": "application/json",
        "Authorization": f"Bearer {cfg['api_key']}",
        "User-Agent": "promptfoo-grill-chunks-evals/1.0",
    }

    last_error: Exception | None = None
    for attempt in range(1, 5):
        request = urllib.request.Request(url, data=body, headers=headers, method="POST")
        try:
            with urllib.request.urlopen(request, timeout=180) as response:
                data = json.loads(response.read().decode("utf-8"))
            content = data["choices"][0]["message"]["content"]
            if isinstance(content, list):
                content = "".join(
                    part.get("text", "") if isinstance(part, dict) else str(part)
                    for part in content
                )
            content = (content or "").strip()
            if content:
                return content
            last_error = RuntimeError("endpoint returned empty content")
        except (
            urllib.error.HTTPError,
            urllib.error.URLError,
            TimeoutError,
            KeyError,
            ValueError,
            json.JSONDecodeError,
        ) as exc:
            last_error = exc
        if attempt < 4:
            time.sleep(2 * attempt)
    raise SystemExit(f"provider.py: LLM request failed after 4 attempts: {last_error}")


def main() -> None:
    prompt = sys.argv[1] if len(sys.argv) > 1 else ""
    try:
        content = _complete(prompt)
    except SystemExit:
        raise
    except Exception as exc:  # pragma: no cover - defensive
        raise SystemExit(f"provider.py: unexpected failure: {exc}")
    sys.stdout.write(content)


if __name__ == "__main__":
    main()
