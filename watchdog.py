"""Watchdog wrapper — keeps the X monitor alive 24/7.

Runs `cli.py` as a subprocess and restarts it automatically on crash.
No external tools needed (no PM2, no Docker, no supervisor).

Usage:
    py watchdog.py <username> [--tokens 10] [--24x7] [extra cli args...]

The watchdog forwards ALL arguments directly to cli.py.
"""

import subprocess
import sys
import time
from datetime import datetime


MAX_RESTARTS_PER_HOUR = 10
INITIAL_BACKOFF = 5
MAX_BACKOFF = 300


def timestamp() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def main() -> None:
    if len(sys.argv) < 2:
        print(
            "Usage: py watchdog.py <username> [--tokens 10] [--24x7] "
            "[extra cli args...]"
        )
        print()
        print("Ví dụ:")
        print("  py watchdog.py elonmusk --24x7")
        print("  py watchdog.py elonmusk --24x7 --tokens 15 --quiet")
        sys.exit(1)

    cli_args = sys.argv[1:]
    # Ensure --24x7 is included (watchdog implies always-on)
    if "--24x7" not in cli_args:
        cli_args.append("--24x7")

    cmd = [sys.executable, "cli.py"] + cli_args

    restart_count = 0
    restart_times: list[float] = []
    total_restarts = 0
    backoff = INITIAL_BACKOFF

    print(f"[{timestamp()}] 🐕 Watchdog khởi động")
    print(f"[{timestamp()}] Command: {' '.join(cmd)}")
    print(f"[{timestamp()}] Max restart/giờ: {MAX_RESTARTS_PER_HOUR}")
    print()

    while True:
        # Check restart rate
        now = time.time()
        restart_times = [t for t in restart_times if now - t < 3600]
        if len(restart_times) >= MAX_RESTARTS_PER_HOUR:
            print(
                f"[{timestamp()}] ❌ Quá {MAX_RESTARTS_PER_HOUR} restart "
                f"trong 1 giờ — dừng watchdog để tránh spam X."
            )
            sys.exit(1)

        print(f"[{timestamp()}] ▶ Khởi động monitor (lần #{total_restarts + 1})...")
        start = time.monotonic()

        try:
            result = subprocess.run(cmd, cwd=".")
            exit_code = result.returncode
        except KeyboardInterrupt:
            print(f"\n[{timestamp()}] 🛑 Watchdog dừng bởi Ctrl+C")
            sys.exit(0)

        elapsed = time.monotonic() - start
        elapsed_str = f"{int(elapsed)}s"
        if elapsed > 3600:
            hours = int(elapsed // 3600)
            mins = int((elapsed % 3600) // 60)
            elapsed_str = f"{hours}h{mins}m"

        if exit_code == 0 or exit_code == 130:
            # Clean exit or Ctrl+C
            print(
                f"[{timestamp()}] ✅ Monitor dừng sạch "
                f"(exit={exit_code}, ran {elapsed_str})"
            )
            sys.exit(0)

        total_restarts += 1
        restart_times.append(time.time())

        # Adaptive backoff: if it ran for a while, reset backoff
        if elapsed > 300:  # Ran for > 5 min = not a crash loop
            backoff = INITIAL_BACKOFF
        else:
            backoff = min(backoff * 2, MAX_BACKOFF)

        print(
            f"[{timestamp()}] ⚠ Monitor crash "
            f"(exit={exit_code}, ran {elapsed_str}) — "
            f"restart sau {backoff}s "
            f"(tổng restart: {total_restarts})"
        )

        try:
            time.sleep(backoff)
        except KeyboardInterrupt:
            print(f"\n[{timestamp()}] 🛑 Watchdog dừng bởi Ctrl+C")
            sys.exit(0)


if __name__ == "__main__":
    main()
