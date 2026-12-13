"""Measure HTTP receipt latency on a dedicated MySQL/Redis/Kafka stack."""
import argparse
import csv
import re
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from uuid import uuid4

LAB = Path(__file__).resolve().parent
sys.path.insert(0, str(LAB.parent / "issue-offset"))
from compare import choose_campaigns, group_offset, mysql_session, one_line, verify

HEADER = ["block", "mode", "condition", "trial", "partition", "a_offset", "b_offset",
          "post_ms", "after_202_ms", "post_to_result_ms", "unlock_after_202_ms", "lookup_count"]


def admin(sql):
    return verify.compose("exec", "-T", "mysql", "sh", "-c",
                          'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql -NB -u root coupon_db', input_text=sql)


def wait_for(check, seconds=25):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        value = check()
        if value:
            return value
        time.sleep(0.01)
    raise TimeoutError("observation timed out")


def release_after(gate, accepted):
    time.sleep(max(0, accepted + 1 - time.monotonic()))
    assert one_line(gate, "SELECT RELEASE_LOCK('latency-gate');") == "1"
    return time.monotonic()


def start_processing_legacy(a, user, gate, observer):
    assert one_line(gate, "SELECT GET_LOCK('latency-gate',5);") == "1"
    verify.redis("XADD", "coupon:allocations", "*", "couponId", str(a), "userId", str(user),
                 "allocationId", str(uuid4()), "allocatedAt", str(time.time_ns() // 1_000_000))
    # The legacy handler signals from inside its issued_coupon INSERT, after locking campaign A.
    def holder():
        answer = one_line(observer, "SELECT IS_USED_LOCK('latency-owner');")
        return int(answer) if answer.isdigit() else None
    return wait_for(holder)


def sample(a, b, user, locked, gate, observer, timer, partition, page_cadence):
    blocker = start_processing_legacy(a, 800000 + user, gate, observer) if locked else None
    key = uuid4().hex
    assert verify.issue(a, user, key)[0] == 202
    if locked:
        query = f"""SELECT COUNT(*) FROM performance_schema.data_lock_waits w
            JOIN performance_schema.threads t ON t.THREAD_ID=w.BLOCKING_THREAD_ID
            JOIN performance_schema.data_locks l ON l.ENGINE_LOCK_ID=w.REQUESTING_ENGINE_LOCK_ID
            WHERE t.PROCESSLIST_ID={blocker} AND l.OBJECT_SCHEMA='coupon_db' AND l.OBJECT_NAME='coupon'"""
        wait_for(lambda: int(admin(query)) > 0)
    started = time.monotonic()
    assert verify.issue(b, user, key)[0] == 202
    accepted = time.monotonic()
    releasing = timer.submit(release_after, gate, accepted) if locked else None
    polls = 0
    while True:
        polls += 1
        status, body = verify.receipt(b, user, key)
        if status == 200:
            observed = time.monotonic()
            assert body["data"]["status"] == "ISSUED"
            break
        assert status == 202 and time.monotonic() - started < 20, body
        # issue.js polls immediately and increases the next delay by 500 ms after each pending result.
        time.sleep(min(1 + 0.5 * polls, 5) if page_cadence else 0.01)
    released = releasing.result(timeout=5) if locked else None
    assert verify.finished(a, user, key)["status"] == "ISSUED"
    # Session is autocommit. Check source order, key ownership and receipt-to-wallet link.
    result = one_line(observer, f"""SELECT GROUP_CONCAT(CONCAT(r.coupon_id,'/',r.source_offset) ORDER BY r.source_offset)
        FROM issue_request r JOIN issued_coupon i ON i.id=r.issued_coupon_id AND i.coupon_id=r.coupon_id
        WHERE r.request_id='{key}' AND r.user_id={user} AND i.user_id=r.user_id
        AND r.state='ISSUED' AND r.source_partition={partition};""".replace("\n", " "))
    first, second = result.split(",")
    start = int(first.split("/")[1])
    assert [first, second] == [f"{a}/{start}", f"{b}/{start + 1}"]
    if locked:
        assert one_line(observer, f"SELECT COUNT(*) FROM issued_coupon WHERE coupon_id={a} AND user_id={800000 + user};") == "1"
    return [partition, start, start + 1, round(1000 * (accepted-started), 3),
            round(1000 * (observed-accepted), 3), round(1000 * (observed-started), 3),
            round(1000 * (released-accepted), 3) if locked else "", polls]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--parallel-image", required=True)
    parser.add_argument("--page-cadence", action="store_true",
                        help="repeat one block per mode with the web page's lookup interval")
    args = parser.parse_args()
    if not re.fullmatch(r"coupon-it-[a-z0-9-]+", verify.PROJECT):
        parser.error("use a dedicated coupon-it-* stack")
    verify.until(lambda: verify.api("1/stock")[0] == 200, 90)
    partition, (a, b, _) = choose_campaigns()
    # Unique event IDs keep tests independent, including reruns on an existing stack.
    # Only synthetic legacy applications enter this gate. New A/B requests use the normal path.
    admin(f"""DELIMITER //
        CREATE TRIGGER latency_legacy_gate BEFORE INSERT ON issued_coupon FOR EACH ROW
        BEGIN
          IF NEW.coupon_id={a} AND NEW.user_id BETWEEN 800000 AND 899999 THEN
            IF GET_LOCK('latency-owner',5) <> 1 OR GET_LOCK('latency-gate',30) <> 1 THEN
              SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='lab gate timeout';
            END IF;
            DO RELEASE_LOCK('latency-gate'), RELEASE_LOCK('latency-owner');
          END IF;
        END//
        DELIMITER ;
    """)
    user = 100
    try:
        with tempfile.TemporaryDirectory() as tmp, args.output.open("x", newline="") as out:
            override = Path(tmp) / "worker.yaml"
            override.write_text("services:\n  worker:\n    image: ${LATENCY_WORKER_IMAGE}\n")
            writer = csv.writer(out, lineterminator="\n")
            writer.writerow(HEADER)
            modes = ["parallel", "spring", "ring"]
            for block in range(1 if args.page_cadence else 3):
                for mode in modes[block:] + modes[:block]:
                    verify.ENV["LATENCY_WORKER_IMAGE"] = args.parallel_image if mode == "parallel" else f"{verify.PROJECT}-worker"
                    verify.ENV["COUPON_ISSUE_MODE"] = "spring" if mode == "spring" else "ring"
                    verify.ENV["COUPON_ISSUE_REUSE"] = "OFF"  # Original four-slot baseline.
                    verify.ENV["COUPON_ISSUE_POLL_SIZE"] = "2"
                    verify.compose("-f", "compose.yaml", "-f", override, "up", "-d", "--no-build",
                                   "--no-deps", "--force-recreate", "worker")
                    warm = uuid4().hex
                    user += 1
                    assert verify.issue(a, user, warm)[0] == 202
                    assert verify.finished(a, user, warm)["status"] == "ISSUED"
                    print("warmed", block + 1, mode, flush=True)
                    with mysql_session() as gate, mysql_session() as observer, ThreadPoolExecutor(1) as timer:
                        try:
                            # One excluded sample per condition per new JVM, then ten pairs.
                            for trial in range(11):
                                conditions = (True, False) if (block + trial) % 2 else (False, True)
                                for locked in conditions:
                                    user += 1
                                    row = sample(a, b, user, locked, gate, observer, timer, partition, args.page_cadence)
                                    if trial:
                                        writer.writerow([block + 1, mode, "held" if locked else "free", trial, *row])
                                        out.flush()
                            verify.until(lambda: group_offset(partition) == row[2] + 1, 30)
                        finally:
                            gate.stdin.close()
                            observer.stdin.close()
                    print("verified", block + 1, mode, flush=True)
            for event in (a, b):
                assert verify.sql(f"SELECT issued_quantity=(SELECT COUNT(*) FROM issued_coupon WHERE coupon_id={event}) FROM coupon WHERE id={event}") == "1"
    finally:
        admin("DROP TRIGGER latency_legacy_gate")


if __name__ == "__main__":
    main()
