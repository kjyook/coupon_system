"""Compare a locked first application across two poll batches on a dedicated local stack."""

from collections import defaultdict
import argparse
import csv
from pathlib import Path
import re
import sys
import time
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "docs/experiments/issue-sql"))
from measure import mysql_session, one_line, verify

TOPIC = "coupon.issue.requests"


def group_offset(partition):
    report = verify.compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-consumer-groups.sh",
                            "--bootstrap-server", "localhost:29092", "--group", "coupon-issuance", "--describe")
    for line in report.splitlines():
        fields = line.split()
        if fields[:3] == ["coupon-issuance", TOPIC, str(partition)] and fields[3].isdigit():
            return int(fields[3])
    return -1


def choose_campaigns():
    by_partition = defaultdict(list)
    for _ in range(9):
        event = verify.campaign(500)
        assert verify.issue(event, 1, "warm")[0] == 202
        assert verify.finished(event, 1, "warm")["status"] == "ISSUED"
        pid = int(verify.sql(f"SELECT source_partition FROM issue_request WHERE coupon_id={event}"))
        by_partition[pid].append(event)
        if len(by_partition[pid]) == 3:
            return pid, by_partition[pid]
    raise AssertionError("could not find three campaigns on the same partition")


def wait_for_db_lock(blocker):
    sql = f"""SELECT COUNT(*) FROM performance_schema.data_lock_waits w
        JOIN performance_schema.threads t ON t.THREAD_ID=w.BLOCKING_THREAD_ID
        WHERE t.PROCESSLIST_ID={int(blocker)}"""
    def waiting():
        count = verify.compose("exec", "-T", "mysql", "sh", "-c",
            'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql -NB -u root', input_text=sql)
        return int(count) > 0
    verify.until(waiting, 60)


def run_round(mode, poll_size, arrival, trial, partition, events):
    a, b, c = events
    verify.ENV["COUPON_ISSUE_MODE"] = mode
    verify.ENV["COUPON_ISSUE_REUSE"] = "OFF"  # Original four-slot baseline.
    verify.ENV["COUPON_ISSUE_POLL_SIZE"] = str(poll_size)
    verify.compose("stop", "worker")
    start = verify.kafka_offsets(TOPIC)[partition]
    tag = uuid4().hex[:12]
    base = 60000 + 10 * trial
    # Distinct receipts even if this experiment is rerun against the same project.
    batch = [(a, base, "A1"), (b, base, "B1"), (a, base+1, "A2"),
             (b, base+1, "B2"), (c, base, "C1")]
    query = (f"SELECT COALESCE(GROUP_CONCAT(RIGHT(request_id,2) ORDER BY source_offset),'empty') "
             f"FROM issue_request WHERE coupon_id IN ({a},{b},{c}) AND request_id LIKE '{tag}%';")
    def publish(applications):
        for event, user, label in applications:
            assert verify.issue(event, user, tag+label)[0] == 202

    with mysql_session() as lock, mysql_session() as observer:
        try:
            assert one_line(lock, f"START TRANSACTION; SELECT id FROM coupon WHERE id={a} FOR UPDATE;") == str(a)
            blocker = one_line(lock, "SELECT CONNECTION_ID();")
            publish(batch if arrival == "backlog" else batch[:1])
            verify.compose("up", "-d", "--no-build", "--no-deps", "--force-recreate", "worker")
            wait_for_db_lock(blocker)
            if arrival == "after-lock":
                publish(batch[1:])
            time.sleep(1)
            before = one_line(observer, query)
            committed_during = group_offset(partition)
            assert committed_during == start, (committed_during, start)
            if arrival == "backlog":
                assert before == ("B1" if (mode, poll_size) == ("spring", 2) else "B1,B2"), before
            elif mode == "spring":
                assert before == "empty", before
            else:
                assert before in ("B1", "B1,B2"), before
            assert one_line(lock, "COMMIT; SELECT 1;") == "1"
            verify.until(lambda: one_line(observer, query) == "A1,B1,A2,B2,C1", 20)
        finally:
            lock.stdin.close()
            observer.stdin.close()
    verify.until(lambda: group_offset(partition) == start+len(batch))
    result = verify.sql(f"""SELECT r.coupon_id,r.user_id,RIGHT(r.request_id,2),r.state,
           r.source_offset,i.id,i.user_id FROM issue_request r JOIN issued_coupon i ON i.id=r.issued_coupon_id
           WHERE r.coupon_id IN ({a},{b},{c}) AND r.request_id LIKE '{tag}%' ORDER BY r.source_offset""")
    previous = {}
    assert len(result.splitlines()) == len(batch)
    for index, (row, expected) in enumerate(zip(result.splitlines(), batch)):
        event, user, label, state, offset, owned, owner = row.split()
        assert (int(event), int(user), label) == expected
        assert int(offset) == start + index and state == "ISSUED" and user == owner
        assert int(owned) > previous.get(event, 0)
        previous[event] = int(owned)
    return [mode, poll_size, arrival, trial, partition, start, before, committed_during, start+len(batch)]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    if not re.fullmatch(r"coupon-it-[a-z0-9-]+", verify.PROJECT):
        parser.error("choose a dedicated coupon-it-* Compose project")
    verify.until(lambda: verify.api("1/stock")[0] == 200, 120)
    partition, events = choose_campaigns()
    print("testing partition", partition, "campaigns", events, flush=True)
    with args.output.open("x", newline="") as out:
        writer = csv.writer(out, lineterminator="\n")
        writer.writerow(["mode","max_poll_records","arrival","trial","partition","first_offset","visible_before_release",
                         "committed_while_locked","committed_after"])
        trial = 0
        variants = [("ring",2), ("spring",2), ("spring",4)]
        for arrival in ("backlog", "after-lock"):
            for rotation in range(len(variants)):
                for mode, poll_size in variants[rotation:] + variants[:rotation]:
                    trial += 1
                    row = run_round(mode, poll_size, arrival, trial, partition, events)
                    writer.writerow(row)
                    out.flush()
                    print(row, flush=True)


if __name__ == "__main__":
    main()
