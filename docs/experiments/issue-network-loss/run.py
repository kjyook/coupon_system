"""Run a non-graceful Kafka handoff on the dedicated two-network Compose stack."""
import argparse
import csv
import json
import re
import subprocess
import sys
import time
from pathlib import Path

LAB = Path(__file__).resolve().parent
ROOT = LAB.parents[2]
sys.path.insert(0, str(LAB.parent / "issue-sql"))
from measure import mysql_session, one_line, verify

TOPIC = "coupon.issue.requests"
GROUP = "coupon-issuance"
MINJI, JUNHO = 101, 102
COLUMNS = ("trial", "gate", "event", "partition", "minji_offset", "junho_offset", "broker_before_cut",
           "a_queued", "b_first", "b_client", "a_connection", "a_connection_after_cut", "b_connection",
           "b_waited_on_a", "broker_before_unlock", "b_committed", "broker_final", "a_decided",
           "minji_result", "minji_issued_id", "junho_result", "stock_issued", "wallet_rows", "a_revoked_before_decisions")


def docker(*args):
    return subprocess.run(["docker", *args], text=True, check=True, capture_output=True, timeout=45).stdout


def cid(service):
    return verify.compose("ps", "-q", service)


def networks(container):
    return json.loads(docker("inspect", "--format", "{{json .NetworkSettings.Networks}}", container))


def logs(container):
    return docker("logs", container)


def log_value(container, pattern):
    match = re.search(pattern, logs(container), re.M)
    return match and match.groups()


def describe(partition):
    report = verify.compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-consumer-groups.sh",
                            "--bootstrap-server", "localhost:29092", "--group", GROUP, "--describe")
    for line in report.splitlines():
        fields = line.split()
        if fields[:3] == [GROUP, TOPIC, str(partition)] and fields[3].isdigit():
            return int(fields[3]), fields[-2].lstrip("/"), fields[-1]
    return -1, "", ""


def warm_partitions():
    seen = {}
    for _ in range(32):
        event = verify.campaign(1)
        assert verify.issue(event, 1, "warm")[0] == 202
        assert verify.finished(event, 1, "warm")["status"] == "ISSUED"
        partition, offset = map(int, verify.sql(
            f"SELECT source_partition,source_offset FROM issue_request WHERE coupon_id={event}").split())
        seen[partition] = offset + 1
        if len(seen) == 2:
            for p, offset in seen.items():
                verify.until(lambda: describe(p)[0] == offset)
            return
    raise RuntimeError("could not warm both partitions")


def lock_wait(blocker, waiter):
    query = f"""
        SELECT COUNT(*) FROM performance_schema.data_lock_waits w
        JOIN performance_schema.threads a ON a.THREAD_ID=w.BLOCKING_THREAD_ID
        JOIN performance_schema.threads b ON b.THREAD_ID=w.REQUESTING_THREAD_ID
        JOIN performance_schema.data_locks l ON l.ENGINE_LOCK_ID=w.REQUESTING_ENGINE_LOCK_ID
        WHERE a.PROCESSLIST_ID={int(blocker)} AND b.PROCESSLIST_ID={int(waiter)}
        AND l.OBJECT_SCHEMA='coupon_db' AND l.OBJECT_NAME='coupon';
    """
    count = verify.compose("exec", "-T", "mysql", "sh", "-c",
                           'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql -u root -NB', input_text=query)
    return int(count) > 0


def result(event, partition, start, gate):
    rows = verify.sql(f"""
        SELECT user_id,request_id,state,IFNULL(issued_coupon_id,0),source_partition,source_offset
        FROM issue_request WHERE coupon_id={event} ORDER BY source_offset
    """).splitlines()
    assert len(rows) == 2, rows
    winner, loser = (r.split() for r in rows)
    issued_id = int(winner[3])
    assert winner == [str(MINJI), "split-"+gate, "ISSUED", str(issued_id), str(partition), str(start)] and issued_id>0
    assert loser == [str(JUNHO), "split-junho", "CLOSED", "0", str(partition), str(start+1)]
    assert verify.sql(f"SELECT id,user_id FROM issued_coupon WHERE coupon_id={event}").split() == [str(issued_id), str(MINJI)]
    assert verify.sql(f"SELECT issued_quantity,total_quantity FROM coupon WHERE id={event}").split() == ["1","1"]
    return issued_id


def run(trial, gate):
    broker_net = verify.PROJECT + "_broker"
    storage_net = verify.PROJECT + "_storage"
    if trial != 1:
        verify.compose("stop", "-t", "4", "worker-b")
        verify.compose("up", "-d", "--no-build", "--no-deps", "--force-recreate", "worker")
    a = cid("worker")
    old_networks = networks(a)
    assert set(old_networks) == {broker_net, storage_net}
    broker_container = networks(cid("kafka"))
    assert set(broker_container) == {broker_net} and set(networks(cid("mysql"))) == {storage_net}
    event = verify.campaign(1)
    with mysql_session() as gate_owner:
        try:
            lock_name = f"split-{event}"
            assert one_line(gate_owner, f"SELECT GET_LOCK('{lock_name}',5);") == "1"
            assert verify.issue(event, MINJI, "split-"+gate)[0] == 202
            assert verify.issue(event, JUNHO, "split-junho")[0] == 202
            pattern = rf"LAB_QUEUED {event} (\d+) (\d+) (\d+)$"
            verify.until(lambda: len(re.findall(pattern, logs(a), re.M)) == 2)
            (first_user, part, offset), (second_user, other, second) = re.findall(pattern, logs(a), re.M)
            partition, start = int(part), int(offset)
            assert (int(first_user), int(second_user), other, int(second)) == (MINJI, JUNHO, part, start+1)
            a_conn, = verify.until(lambda: log_value(a, rf"LAB_DB A {event} {MINJI} {gate} (\d+)$"))
            before, host, _ = describe(partition)
            assert before == start and host == old_networks[broker_net]["IPAddress"], (before,host,start)
            print(f"trial {trial} {gate} A holds {event}, partition {part} offsets {start},{second}", flush=True)

            # A keeps running. Only its broker endpoint is detached, including existing heartbeats.
            docker("network", "disconnect", broker_net, a)
            assert set(networks(a)) == {storage_net} and networks(a)[storage_net]["IPAddress"] == old_networks[storage_net]["IPAddress"]
            verify.compose("up", "-d", "--no-build", "--no-deps", "worker-b")
            b = cid("worker-b")
            b_host = networks(b)[broker_net]["IPAddress"]
            b_conn, = verify.until(lambda: log_value(b, rf"LAB_DB B {event} {MINJI} before-lock (\d+)$"), 90)
            b_first_user, b_part, b_offset = re.findall(pattern, logs(b), re.M)[0]
            assert (int(b_first_user), b_part, int(b_offset)) == (MINJI, part, start)

            saw_wait = gate == "before-commit"
            if saw_wait:
                verify.until(lambda: lock_wait(a_conn, b_conn), 25)
            else:
                verify.until(lambda: log_value(b, rf"LAB_COMMIT {TOPIC}-{part} ({start+2})$"))
                early_id = result(event, partition, start, gate)
            at_unlock, host, client = describe(partition)
            assert host == b_host and client.startswith("issue-ring-"), (host, b_host, client)
            assert at_unlock == (start if saw_wait else start+2), at_unlock
            assert one_line(gate_owner, f"SELECT RELEASE_LOCK('{lock_name}');") == "1"
            after, = verify.until(lambda: log_value(a, rf"LAB_RELEASE A {event} (\d+)$"))
            assert after == a_conn
            verify.until(lambda: log_value(a, rf"LAB_DECIDED {event} {JUNHO} ({start+1})$"))
            verify.until(lambda: log_value(b, rf"LAB_COMMIT {TOPIC}-{part} ({start+2})$"))
            final, final_host, _ = describe(partition)
            assert (final, final_host) == (start+2, b_host)
            final_id = result(event, partition, start, gate)
            if not saw_wait:
                assert final_id == early_id
            from_queue = logs(a).split(f"LAB_QUEUED {event} {MINJI} ", 1)[1]
            until_done = from_queue.split(f"LAB_DECIDED {event} {JUNHO} {start+1}",1)[0]
            revoked = f"LAB_REVOKE {TOPIC}-{part}" in until_done
            assert not revoked and f"LAB_DECIDED {event} {MINJI} {start}" in until_done
            assert set(networks(a)) == {storage_net}
            return (trial,gate,event,part,start,start+1,before,2,b_offset,client,a_conn,after,b_conn,
                    saw_wait,at_unlock,start+2,final,2,"ISSUED",final_id,"CLOSED",1,1,revoked)
        finally:
            gate_owner.stdin.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if not re.fullmatch(r"coupon-it-split[a-z0-9-]*", verify.PROJECT):
        parser.error("use a dedicated coupon-it-split* Compose project")
    verify.ENV["COMPOSE_FILE"] = str(ROOT/"compose.yaml") + ":" + str(LAB/"compose.yaml")
    verify.until(lambda: verify.api("1/stock")[0] == 200, 120)
    assert not cid("worker-b"), "start with A alone"
    warm_partitions()
    with args.output.open("x", newline="") as out:
        writer = csv.writer(out, lineterminator="\n")
        writer.writerow(COLUMNS)
        for i, gate in enumerate(["before-commit","before-lock"] * 3, 1):
            row = run(i,gate)
            writer.writerow(row)
            out.flush()
            print(row, flush=True)


if __name__ == "__main__":
    main()
