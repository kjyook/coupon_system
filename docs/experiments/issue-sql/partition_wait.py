"""Hold one campaign row and observe other campaigns on the same and different Kafka partitions."""

from collections import defaultdict
import re
import sys
import time
from uuid import uuid4

from measure import mysql_session, one_line, verify


def main():
    if not re.fullmatch(r"coupon-it-[a-z0-9-]+", verify.PROJECT):
        sys.exit("choose a separate coupon-it-* Compose project")
    # Let actual broker placement determine the fixtures.
    by_partition = defaultdict(list)
    for _ in range(32):
        event = verify.campaign(10)
        assert verify.issue(event, 1, "warm")[0] == 202
        assert verify.finished(event, 1, "warm")["status"] == "ISSUED"
        partition = int(verify.sql(f"SELECT source_partition FROM issue_request WHERE coupon_id={event}"))
        by_partition[partition].append(event)
        if len(by_partition) >= 2 and max(map(len, by_partition.values())) >= 2:
            break
    shared = next(p for p, events in by_partition.items() if len(events) >= 2)
    other = next(p for p in by_partition if p != shared)
    a, b = by_partition[shared][:2]
    c = by_partition[other][0]
    key = uuid4().hex
    events = (a, b, c)

    def completed():
        rows = verify.sql(f"SELECT coupon_id FROM issue_request WHERE request_id='{key}' AND state='ISSUED'")
        return {int(line) for line in rows.splitlines()}

    with mysql_session() as conn:
        try:
            assert one_line(conn, f"START TRANSACTION; SELECT id FROM coupon WHERE id={a} FOR UPDATE;") == str(a)
            blocker = int(one_line(conn, "SELECT CONNECTION_ID();"))
            assert verify.issue(a, 2, key)[0] == 202
            check_wait = f"""SELECT COUNT(*) FROM performance_schema.data_lock_waits w
                JOIN performance_schema.threads t ON t.THREAD_ID=w.BLOCKING_THREAD_ID
                WHERE t.PROCESSLIST_ID={blocker}"""
            def worker_waiting():
                result = verify.compose("exec", "-T", "mysql", "sh", "-c",
                    'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql -NB -u root', input_text=check_wait)
                return int(result) > 0
            verify.until(worker_waiting, 10)
            for event in (b, c):
                assert verify.issue(event, 2, key)[0] == 202
            verify.until(lambda: c in completed(), 10)
            time.sleep(2)
            assert completed() == {c}
            print(f"holding campaign {a}, partition {shared}: {a} and {b} pending; "
                  f"campaign {c} on partition {other} issued", flush=True)
            assert one_line(conn, "COMMIT; SELECT 1;") == "1"
        finally:
            conn.stdin.close()
    verify.until(lambda: completed() == set(events), 10)
    print("all three issued after release", flush=True)


if __name__ == "__main__":
    main()
