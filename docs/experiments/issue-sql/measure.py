"""Measure the time to commit a fixed Kafka backlog on an isolated coupon-it-* stack."""

import argparse
import asyncio
import csv
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "scripts"))
import verify


def mysql_session():
    return subprocess.Popen(
        ["docker", "compose", "-p", verify.PROJECT, "exec", "-T", "mysql", "sh", "-c",
         'MYSQL_PWD="$MYSQL_PASSWORD" exec mysql --unbuffered -NB -u "$MYSQL_USER" "$MYSQL_DATABASE"'],
        cwd=ROOT, env=verify.ENV, text=True, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
    )


def one_line(session, sql):
    session.stdin.write(sql + "\n")
    session.stdin.flush()
    line = session.stdout.readline()
    if not line:
        raise RuntimeError("MySQL session closed before returning its result")
    return line.strip()


def batch(event, start_user, size, unique_users):
    users = [start_user + index % unique_users for index in range(size)]
    scope = f"coupon_id={event} AND user_id BETWEEN {start_user} AND {start_user+unique_users-1}"
    with mysql_session() as session:
        try:
            assert one_line(session, f"START TRANSACTION; SELECT id FROM coupon WHERE id={event} FOR UPDATE;") == str(event)
            replies = asyncio.run(verify.burst(event, users))
            assert all(code == 202 for _, code, _, _ in replies)
            start = time.perf_counter()
            assert one_line(session, "COMMIT; SELECT 1;") == "1"
            while int(one_line(session, f"SELECT COUNT(*) FROM issue_request WHERE {scope};")) < size:
                if time.perf_counter() - start > 120:
                    raise TimeoutError("worker did not drain the batch")
                time.sleep(0.01)
            elapsed_ms = (time.perf_counter() - start) * 1000
        finally:
            session.stdin.close()
    # Check original receipt identities, first eligible offsets, owner IDs and validity to the millisecond.
    rows = verify.sql(f"""SELECT r.user_id,r.request_id,r.state,r.source_offset,r.source_partition,
                i.user_id,TIMESTAMPDIFF(MICROSECOND,i.issued_at,i.expired_at)
            FROM (SELECT * FROM issue_request WHERE {scope}) r
            JOIN issued_coupon i ON i.id=r.issued_coupon_id AND i.coupon_id=r.coupon_id
            ORDER BY r.source_offset""")
    seen = set()
    receipts = set()
    partitions = set()
    for line in rows.splitlines():
        user, receipt, state, _, partition, owner, validity_us = line.split()
        assert owner == user and int(validity_us) == 7 * 86400 * 1_000_000
        assert state == ("DUPLICATE" if user in seen else "ISSUED")
        seen.add(user)
        receipts.add((int(user), receipt))
        partitions.add(partition)
    assert receipts == {(u, body["data"]["requestId"]) for u, _, body, _ in replies}
    assert len(seen) == unique_users and len(partitions) == 1
    return round(elapsed_ms, 2), partitions.pop()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for variant in ("before", "clock", "final"):
        parser.add_argument("--" + variant, required=True, help="locally built worker image")
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    if not re.fullmatch(r"coupon-it-[a-z0-9-]+", verify.PROJECT):
        parser.error("choose a separate coupon-it-* Compose project")
    verify.until(lambda: verify.api("1/stock")[0] == 200, 100)
    event = verify.campaign(1000000)
    user = 100000
    with tempfile.TemporaryDirectory() as directory, args.output.open("x", newline="") as output:
        override = Path(directory) / "worker.yml"
        override.write_text("services:\n  worker:\n    image: ${MEASURE_WORKER_IMAGE}\n")
        writer = csv.writer(output)
        writer.writerow(["round","variant","repeat","requests","unique_users","partition","drain_ms"])
        for run, order in enumerate([("clock","final","before"), ("final","before","clock"), ("before","clock","final")], 1):
            for variant in order:
                subprocess.run(["docker", "compose", "-p", verify.PROJECT, "-f", "compose.yaml",
                                "-f", str(override), "up", "-d", "--no-deps", "--no-build",
                                "--force-recreate", "worker"], cwd=ROOT, check=True,
                               env=dict(verify.ENV, MEASURE_WORKER_IMAGE=getattr(args, variant)))
                # Warm both the successful and the conflicting INSERT paths on the freshly started worker.
                for distinct in (300, 30):
                    batch(event, user, 300, distinct)
                    user += 500
                for repeat in (1, 2):
                    mix = (400, 40) if (run + repeat) % 2 else (40, 400)
                    for distinct in mix:
                        ms, partition = batch(event, user, 400, distinct)
                        user += 500
                        writer.writerow([run, variant, repeat, 400, distinct, partition, ms])
                        output.flush()
                        print(run, variant, repeat, distinct, ms, flush=True)


if __name__ == "__main__":
    main()
