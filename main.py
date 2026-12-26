import sys
import argparse
import time
import traceback
from datetime import datetime, timedelta, timezone
from pathlib import Path

from context.archive import review_day
from context.constant import BASE_DIR, TIME_ZONE
from context.pipeline import run_analysis
from context.util import log, seconds_until_next_run


sys.dont_write_bytecode = True

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Download Pivotal Weather model imagery in parallel (beta API)")
    parser.add_argument("--out", type=Path, default=BASE_DIR, help="Output directory for downloaded images")
    parser.add_argument("--workers", type=int, default=12, help="Thread pool size")
    parser.add_argument("--debug", action="store_true", help="Run once and exit without scheduled retries")
    parser.add_argument("--no-gpt", action="store_true", help="Do not call chatgpt.")
    parser.add_argument("--wait", action="store_true", help="Do not run immediately on startup; wait until the next scheduled run time.")
    parser.add_argument("--run-again", action="store_true", help="Decide if trigger the afternoon run.")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    if args.debug:
        run_analysis(args)
        return

    def do_sleep(run_again):
        sleep_seconds = seconds_until_next_run(run_again)
        next_run = datetime.now(timezone.utc).astimezone(TIME_ZONE) + timedelta(seconds=sleep_seconds)
        log(f"Next run scheduled at {next_run.strftime('%Y-%m-%d %H:%M %Z')} ({sleep_seconds}s)")
        time.sleep(sleep_seconds)

    if args.wait:
        do_sleep(args.run_again)

    while True:
        started = datetime.now(TIME_ZONE)
        for delay in (0, 300, 900):
            if delay:
                log(f"Retrying failed forecast in {delay}s")
                time.sleep(delay)
            try:
                run_again = run_analysis(args)
                break
            except Exception:
                log(traceback.format_exc())
        else:
            log("Forecast failed after three attempts. Keeping the last published report.")
            run_again = True  # Preserve the afternoon fallback after a failed morning.
        if started.hour < 12 and not args.no_gpt:
            for age in (1, 2, 3):
                target = started.date() - timedelta(days=age)
                try:
                    review_day(args.out, target)
                except Exception:
                    log(f"Independent operations review failed for {target}: {traceback.format_exc()}")
        do_sleep(run_again)


if __name__ == "__main__":
    main()
