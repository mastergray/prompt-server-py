#!/usr/local/bin/python
"""Credential-free Claude CLI substitute for restart staging."""

from pathlib import Path
import signal
import sys
import time


def main() -> None:
    prompt = sys.argv[-1]
    if prompt == "hold: interrupted":
        print("saved partial", flush=True)
        while True:
            signal.pause()
    if prompt == "gate: first pending":
        while not Path("/tmp/release-first-pending").exists():
            time.sleep(0.025)
    print(f"staging result: {prompt}", flush=True)


if __name__ == "__main__":
    main()
