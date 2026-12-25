#!/usr/bin/env python3
"""Retry a command on bounded transient dependency/network failures."""

from __future__ import annotations

import argparse
import subprocess
import sys
import time
from collections.abc import Sequence

TRANSIENT_PATTERNS = (
    "unresolved dependency:",
    "module not found:",
    "could not transfer artifact",
    "failed to collect dependencies",
    "connection reset by peer",
    "connection timed out",
    "read timed out",
    "unknownhostexception",
    "sockettimeoutexception",
    "temporary failure in name resolution",
)
DEFAULT_ATTEMPTS = 3
DEFAULT_DELAY_SECONDS = 5.0


def is_transient(output: str) -> bool:
    lowered = output.lower()
    return any(pattern in lowered for pattern in TRANSIENT_PATTERNS)


def run_with_retry(command: Sequence[str], *, attempts: int, delay: float) -> int:
    for attempt in range(1, attempts + 1):
        process = subprocess.Popen(
            command,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            bufsize=1,
        )
        lines: list[str] = []
        assert process.stdout is not None
        for line in process.stdout:
            print(line, end="", flush=True)
            lines.append(line)
        returncode = process.wait()
        output = "".join(lines)
        if returncode == 0:
            return 0
        transient = is_transient(output)
        if attempt < attempts and transient:
            print(
                f"\n[retry-transient] transient failure detected (attempt {attempt}/{attempts}); "
                f"retrying in {delay:g}s...\n",
                file=sys.stderr,
                flush=True,
            )
            time.sleep(delay)
            continue
        if attempt == attempts and transient:
            print(
                f"[retry-transient] giving up after {attempts} attempts",
                file=sys.stderr,
                flush=True,
            )
        return returncode
    return 1


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--attempts", type=int, default=DEFAULT_ATTEMPTS)
    parser.add_argument("--delay", type=float, default=DEFAULT_DELAY_SECONDS)
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args(argv)
    command = list(args.command)
    if command and command[0] == "--":
        command = command[1:]
    if not command:
        parser.error("missing command after --")
    if args.attempts < 1:
        parser.error("--attempts must be >= 1")
    if args.delay < 0:
        parser.error("--delay must be >= 0")
    return run_with_retry(command, attempts=args.attempts, delay=args.delay)


if __name__ == "__main__":
    sys.exit(main())
