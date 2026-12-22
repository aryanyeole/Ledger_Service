"""Concurrent transfer load for scripts\\drill-alert.ps1's hikari-pending drill (D-186). Standard library only.

Each of --concurrency threads loops POST /v1/transfers (from --from-account to --to-account, --amount, a fresh
Idempotency-Key each time) until --stop-file exists or --max-seconds pass. With the source account held FOR UPDATE by
another session, every request holds a pool connection for ledger.db.lock-timeout (5 s) and returns 503, so more
threads than the pool has connections keep threads waiting for a connection (hikaricp_connections_pending > 0).

The API key comes from the DRILL_API_KEY environment variable, never from the command line, and is never printed.
Prints one JSON line when every thread has started and one JSON summary at the end: request counts by status.
"""

import argparse
import json
import os
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid
from collections import Counter


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", default="http://127.0.0.1:8080")
    parser.add_argument("--from-account", type=int, required=True)
    parser.add_argument("--to-account", type=int, required=True)
    parser.add_argument("--amount", default="0.01")
    parser.add_argument("--concurrency", type=int, required=True)
    parser.add_argument("--stop-file", required=True)
    parser.add_argument("--max-seconds", type=float, default=180)
    args = parser.parse_args()
    key = os.environ.get("DRILL_API_KEY")
    if not key:
        print(json.dumps({"error": "DRILL_API_KEY is not set"}), flush=True)
        return 2

    body = json.dumps(
        {"from_account_id": args.from_account, "to_account_id": args.to_account, "amount": args.amount}
    ).encode()
    deadline = time.monotonic() + args.max_seconds
    counts: Counter = Counter()
    lock = threading.Lock()
    started = threading.Barrier(args.concurrency + 1)

    def stopped() -> bool:
        return time.monotonic() > deadline or os.path.exists(args.stop_file)

    def loop() -> None:
        started.wait()
        while not stopped():
            request = urllib.request.Request(
                args.base_url + "/v1/transfers",
                data=body,
                method="POST",
                headers={
                    "Content-Type": "application/json",
                    "X-Api-Key": key,
                    "Idempotency-Key": f"drill-{uuid.uuid4()}",
                },
            )
            try:
                with urllib.request.urlopen(request, timeout=60) as response:
                    status = str(response.status)
                    response.read()
            except urllib.error.HTTPError as ex:
                status = str(ex.code)
                ex.read()
            except (urllib.error.URLError, OSError) as ex:
                status = type(ex).__name__
                time.sleep(0.2)
            with lock:
                counts[status] += 1

    threads = [threading.Thread(target=loop, daemon=True) for _ in range(args.concurrency)]
    for t in threads:
        t.start()
    begun = time.monotonic()
    started.wait()
    print(json.dumps({"started": args.concurrency}), flush=True)
    for t in threads:
        t.join()
    print(json.dumps({"seconds": round(time.monotonic() - begun, 1), "by_status": dict(sorted(counts.items()))}), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
