"""Run only on an isolated coupon-it-* stack with the default WORK consumer."""
import re
import time
from contextlib import contextmanager
from uuid import uuid4

from compare import (TOPIC, choose_campaigns, group_offset, mysql_session, one_line,
                     verify, wait_for_db_lock)


@contextmanager
def lock(event):
    with mysql_session() as gate:
        try:
            connection = one_line(gate, "SELECT CONNECTION_ID();")
            sql = f"START TRANSACTION; SELECT id FROM coupon WHERE id={event} FOR UPDATE;"
            assert one_line(gate, sql) == str(event)
            yield connection
        finally:
            one_line(gate, "ROLLBACK; SELECT 1;")
            gate.stdin.close()


def issue_many(event, users, tag):
    for user in users:
        assert verify.issue(event, user, f"{tag}-{user}")[0] == 202


def issued(event, tag):
    data = verify.sql(f"""SELECT r.user_id,i.id FROM issue_request r
        JOIN issued_coupon i ON i.id=r.issued_coupon_id AND i.user_id=r.user_id AND i.coupon_id=r.coupon_id
        WHERE r.coupon_id={event} AND r.request_id LIKE '{tag}-%' AND r.state='ISSUED'
        ORDER BY r.source_offset""")
    return [tuple(map(int, row.split())) for row in data.splitlines()]


def mixed():
    event = verify.campaign(3)
    tag = uuid4().hex
    with lock(event) as blocker:
        issue_many(event, [1], tag)
        wait_for_db_lock(blocker)
        issue_many(event, [2, 2], tag)
        assert verify.issue(event, 2, tag + "-new")[0] == 202
        issue_many(event, [3, 4], tag)
    verify.wait_for_results(event, 5)
    rows = verify.sql(f"""SELECT state,COALESCE(issued_coupon_id,0) FROM issue_request
        WHERE coupon_id={event} ORDER BY source_offset""").splitlines()
    assert [row.split()[0] for row in rows] == ["ISSUED", "ISSUED", "DUPLICATE", "ISSUED", "CLOSED"], rows
    assert rows[1].split()[1] == rows[2].split()[1] != "0"
    assert [r[0] for r in issued(event, tag)] == [1, 2, 3]
    assert verify.sql(f"SELECT issued_quantity FROM coupon WHERE id={event}") == "3"
    print("PASS mixed: 6 records, 5 receipts, 3 ordered winners, duplicate points to original ID", flush=True)


def split():
    partition, (a, b, _) = choose_campaigns()
    tag = uuid4().hex
    constraint = f"hold_user_20_{a}"
    verify.sql(f"""ALTER TABLE issued_coupon ADD CONSTRAINT {constraint}
        CHECK (coupon_id <> {a} OR user_id <> 120)""")
    try:
        with lock(a) as blocker:
            issue_many(a, [101], tag)
            wait_for_db_lock(blocker)
            issue_many(a, range(102, 133), tag)
        verify.until(lambda: len(issued(a, tag)) == 19, 75)
        assert [r[0] for r in issued(a, tag)] == list(range(101, 120))
        issue_many(b, [201], tag)
        verify.until(lambda: len(issued(b, tag)) == 1, 20)
        marker = f"Issue blocked: coupon {a} partition {partition} offset"
        verify.until(lambda: marker in verify.compose("logs", "--tail=1500", "worker"), 30)
        assert verify.sql(f"SELECT COUNT(*) FROM issue_request WHERE coupon_id={a} AND request_id LIKE '{tag}-%'") == "19"
        before = issued(a, tag)
    finally:
        verify.sql(f"ALTER TABLE issued_coupon DROP CHECK {constraint}")
    verify.until(lambda: len(issued(a, tag)) == 32)
    after = issued(a, tag)
    assert after[:19] == before and [r[0] for r in after] == list(range(101, 133))
    print("PASS A20: first 19 committed, A21..32 held, B passed, after repair A1..32 in order", flush=True)


def broker_crash():
    partition, (a, b, _) = choose_campaigns()
    tag = uuid4().hex
    head = verify.kafka_offsets(TOPIC)[partition]
    verify.until(lambda: group_offset(partition) == head)
    try:
        with lock(a) as blocker:
            issue_many(a, [101], tag)
            wait_for_db_lock(blocker)
            issue_many(b, [102], tag)
            verify.until(lambda: len(issued(b, tag)) == 1)
            verify.compose("kill", "-s", "SIGKILL", "kafka")
        # The DB can commit A, while Kafka cannot confirm the new position.
        verify.until(lambda: len(issued(a, tag)) == 1)
        before = issued(a, tag) + issued(b, tag)
    finally:
        verify.compose("start", "kafka")
    verify.until(lambda: group_offset(partition) == head + 2, 120)
    assert issued(a, tag) + issued(b, tag) == before
    print(f"PASS Kafka SIGKILL: DB committed while offline, offset {head} -> {head + 2}, IDs unchanged", flush=True)


def database_crash():
    event = verify.campaign(32)
    tag = uuid4().hex
    trigger = f"interrupt_issue_{event}"

    def admin(statement):
        return verify.compose("exec", "-T", "mysql", "sh", "-c",
            'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql -NB -u root "$MYSQL_DATABASE"', input_text=statement)

    def state():
        return list(map(int, verify.sql(f"""SELECT issued_quantity,
            (SELECT COUNT(*) FROM issued_coupon WHERE coupon_id={event}),
            (SELECT COUNT(*) FROM issue_request WHERE coupon_id={event}) FROM coupon WHERE id={event}""").split()))

    # The named lock belongs to a test connection and vanishes with MySQL. The retry cannot sleep again.
    admin(f"""DELIMITER //
CREATE TRIGGER {trigger} AFTER INSERT ON issued_coupon FOR EACH ROW
BEGIN
    IF NEW.coupon_id={event} AND NEW.user_id=120 AND IS_USED_LOCK('{tag}') IS NOT NULL THEN
        DO SLEEP(90);
    END IF;
END//
DELIMITER ;
""")
    try:
        with mysql_session() as guard:
            assert one_line(guard, f"SELECT GET_LOCK('{tag}',0);") == "1"
            with lock(event) as blocker:
                issue_many(event, [101], tag)
                wait_for_db_lock(blocker)
                issue_many(event, range(102, 133), tag)
            verify.until(lambda: admin("""SELECT t.trx_rows_modified FROM information_schema.innodb_trx t
                JOIN information_schema.processlist p ON p.ID=t.trx_mysql_thread_id
                WHERE p.STATE LIKE '%sleep%' AND t.trx_rows_modified>0"""), 30)
            before = state()
            assert before[0] == before[1] == before[2] and before[0] < 20, before
            verify.compose("kill", "-s", "SIGKILL", "mysql")
        verify.compose("start", "mysql")
        verify.until(lambda: state() == [32, 32, 32], 120)
        assert [r[0] for r in issued(event, tag)] == list(range(101, 133))
        print(f"PASS MySQL SIGKILL at A20: {before[0]} previously committed, 32/32 after automatic replay", flush=True)
    finally:
        verify.compose("start", "mysql")
        verify.until(lambda: admin(f"DROP TRIGGER IF EXISTS {trigger}; SELECT 1;") == "1", 120)


def replay():
    partition, (a, b, _) = choose_campaigns()
    tag = uuid4().hex
    head = verify.kafka_offsets(TOPIC)[partition]
    verify.until(lambda: group_offset(partition) == head)
    with lock(a) as blocker:
        issue_many(a, [101], tag)
        wait_for_db_lock(blocker)
        issue_many(b, range(102, 166), tag)
        verify.until(lambda: len(issued(b, tag)) == 64)
        before = issued(b, tag)
        # Let a checkpoint timer expire without any new records or prefix movement.
        time.sleep(2)
        assert group_offset(partition) == head
        verify.compose("kill", "-s", "SIGKILL", "worker")
    # A plain replay locks B even for duplicate requests. Hold B to prove those calls are skipped.
    try:
        with lock(b) as connection:
            verify.compose("start", "worker")
            # A killed consumer can remain in the group until its session expires.
            verify.until(lambda: group_offset(partition) == head + 65, 120)
            assert verify.sql(f"SELECT COUNT(*) FROM information_schema.processlist WHERE ID={int(connection)}") == "1"
            marker = f"Verified 64 completed issues for {TOPIC}-{partition} at offset {head}"
            assert marker in verify.compose("logs", "worker")
    finally:
        verify.compose("start", "worker")
    assert [r[0] for r in issued(a, tag)] == [101] and issued(b, tag) == before
    print(f"PASS SIGKILL: offset {head} -> {head + 65}, B row locked, skipped 64 DB decisions, IDs unchanged", flush=True)


if __name__ == "__main__":
    if not re.fullmatch(r"coupon-it-[a-z0-9-]+", verify.PROJECT):
        raise SystemExit("Use a dedicated coupon-it-* project")
    verify.until(lambda: verify.api("1/stock")[0] == 200, 120)
    mixed()
    split()
    replay()
    database_crash()
    broker_crash()
