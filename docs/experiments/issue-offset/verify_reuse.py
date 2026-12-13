"""Check the default WORK path with one blocked A and 64 consecutive requests for B."""
import re
from uuid import uuid4

from compare import (TOPIC, choose_campaigns, group_offset, mysql_session, one_line,
                     verify, wait_for_db_lock)


def run(crash):
    partition, (a, b, _) = choose_campaigns()
    # choose_campaigns already issued one coupon per event to user 1.
    head = verify.kafka_offsets(TOPIC)[partition]
    verify.until(lambda: group_offset(partition) == head)
    tag = uuid4().hex[:12]
    query = f"""SELECT r.source_offset, r.user_id, r.coupon_id, i.id
        FROM issue_request r JOIN issued_coupon i ON i.id=r.issued_coupon_id
        AND i.user_id=r.user_id AND i.coupon_id=r.coupon_id
        WHERE r.request_id LIKE '{tag}-%' AND r.source_partition={partition}
        AND r.state='ISSUED' ORDER BY r.source_offset"""

    def rows():
        return [tuple(map(int, line.split())) for line in verify.sql(query).splitlines()]

    killed = False
    try:
        with mysql_session() as gate:
            try:
                blocker = one_line(gate, "SELECT CONNECTION_ID();")
                assert one_line(gate, f"START TRANSACTION; SELECT id FROM coupon WHERE id={a} FOR UPDATE;") == str(a)
                assert verify.issue(a, 101, tag+"-101")[0] == 202
                wait_for_db_lock(blocker)
                for user in range(102, 166):
                    assert verify.issue(b, user, f"{tag}-{user}")[0] == 202
                verify.until(lambda: len(rows()) == 64, 30)
                before = rows()
                assert [r[:3] for r in before] == [(head+i, 101+i, b) for i in range(1, 65)]
                assert all(left[3] < right[3] for left, right in zip(before, before[1:]))
                assert group_offset(partition) == head
                if crash:
                    verify.compose("kill", "-s", "SIGKILL", "worker")
                    killed = True
            finally:
                one_line(gate, "ROLLBACK; SELECT 1;")
                gate.stdin.close()
    finally:
        if killed:
            verify.compose("start", "worker")

    verify.until(lambda: group_offset(partition) == head+65, 120)
    after = rows()
    assert after[0][:3] == (head, 101, a) and after[1:] == before
    for campaign, count in ((a, 2), (b, 65)):
        assert len(verify.db_winners(campaign)) == count
        assert int(verify.sql(f"SELECT issued_quantity FROM coupon WHERE id={campaign}")) == count
    print(f"PASS crash={crash} partition={partition} locked_commit={head} B=64/64 "
          f"final_commit={head+65} unchanged_owned_ids=64", flush=True)


if __name__ == "__main__":
    if not re.fullmatch(r"coupon-it-[a-z0-9-]+", verify.PROJECT):
        raise SystemExit("Use an isolated coupon-it-* project")
    verify.until(lambda: verify.api("1/stock")[0] == 200, 120)
    run(crash=False)
    run(crash=True)
