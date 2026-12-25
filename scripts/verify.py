#!/usr/bin/env python3
"""Run against an isolated coupon-it-* Compose project. Creates a fresh event per scenario."""

import argparse
import asyncio
import collections
import http.client
import json
import os
import re
import resource
import subprocess
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PORT = int(os.environ.get("API_PORT", "48081"))
PROJECT = os.environ.get("COMPOSE_PROJECT_NAME", "coupon-it-local")
ENV = dict(
    os.environ,
    API_PORT=str(PORT),
    MYSQL_PORT=os.getenv("MYSQL_PORT", "43307"),
    REDIS_PORT=os.getenv("REDIS_PORT", "46380"),
    KAFKA_PORT=os.getenv("KAFKA_PORT", "49093"),
)


def compose(*args, input_text=None):
    return subprocess.run(
        ["docker", "compose", "-p", PROJECT, *map(str, args)],
        cwd=ROOT,
        env=ENV,
        input=input_text,
        text=True,
        capture_output=True,
        timeout=150,
        check=True,
    ).stdout.strip()


def sql(statement):
    return compose(
        "exec",
        "-T",
        "mysql",
        "sh",
        "-c",
        'MYSQL_PWD="$MYSQL_PASSWORD" exec mysql --default-character-set=utf8mb4 -N -B -u "$MYSQL_USER" "$MYSQL_DATABASE"',
        input_text=statement,
    )


def redis(*args):
    return compose("exec", "-T", "redis", "redis-cli", "--raw", *args)


def api(path, user=1, payload=None, method="GET", request_id=None):
    conn = http.client.HTTPConnection("127.0.0.1", PORT, timeout=25)
    try:
        body = json.dumps(payload) if payload is not None else None
        headers = {"Content-Type": "application/json"}
        if user is not None:
            headers["X-User-Id"] = str(user)
        if request_id is not None:
            headers["Idempotency-Key"] = request_id
        conn.request(method, "/api/coupons/" + path, body, headers)
        res = conn.getresponse()
        return res.status, json.loads(res.read())
    finally:
        conn.close()


def until(check, seconds=90):
    end = time.monotonic() + seconds
    last = None
    while time.monotonic() < end:
        try:
            last = check()
            if last:
                return last
        except (
            OSError,
            ValueError,
            subprocess.SubprocessError,
            http.client.HTTPException,
        ) as exc:
            last = str(exc)
        time.sleep(0.25)
    raise AssertionError(f"condition timed out: {last}")


def campaign(quantity=100):
    event = int(
        sql(f"""INSERT INTO coupon(name, coupon_type, discount_value, max_discount_amount,
        min_order_amount,total_quantity,valid_days,start_date,end_date) VALUES
        ('통합검증','PERCENTAGE',15,5000,1000,{quantity},7,UTC_TIMESTAMP(3)-INTERVAL 1 HOUR,
        UTC_TIMESTAMP(3)+INTERVAL 1 DAY); SELECT LAST_INSERT_ID();""")
    )
    until(lambda: api(f"{event}/stock")[0] == 200)
    return event


async def burst(event, users, use_requests=None):
    gate = asyncio.Event()

    async def send(user, receipt_id, begin):
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection("127.0.0.1", PORT), 30
        )
        try:
            if use_requests is None:
                path, payload = f"{event}/issue", b""
            else:
                owned, request_id = use_requests[user]
                path, payload = (
                    f"{owned}/use",
                    json.dumps(use_body(request_id)).encode(),
                )
            writer.write(
                (
                    f"POST /api/coupons/{path} HTTP/1.0\r\nHost: localhost\r\n"
                    f"X-User-Id: {user}\r\nIdempotency-Key: {receipt_id}\r\nContent-Type: application/json\r\n"
                    f"Content-Length: {len(payload)}\r\nConnection: close\r\n\r\n"
                ).encode()
                + payload
            )
            await writer.drain()
            raw = await asyncio.wait_for(reader.read(), 40)
            if not raw:
                raise ConnectionResetError("connection closed before HTTP response")
            header, body = raw.split(b"\r\n\r\n", 1)
            return (
                user,
                int(header.split()[1]),
                json.loads(body),
                (time.perf_counter() - begin) * 1000,
            )
        finally:
            writer.close()
            await writer.wait_closed()

    retries = 0

    async def request(user):
        nonlocal retries
        receipt_id = uuid.uuid4().hex
        await gate.wait()
        begin = time.perf_counter()
        for attempt in range(5):
            try:
                return await send(user, receipt_id, begin)
            except (ConnectionError, asyncio.IncompleteReadError):
                if attempt == 4:
                    raise
                retries += 1
                await asyncio.sleep(0.05 * (attempt + 1))

    tasks = [asyncio.create_task(request(user)) for user in users]
    await asyncio.sleep(0)
    gate.set()
    results = await asyncio.gather(*tasks)
    print(f"burst: {len(tasks)} requests, {retries} transport retries", flush=True)
    return results


def issue(event, user, request_id=None):
    return api(f"{event}/issue", user, method="POST", request_id=request_id)


def receipt(event, user, key):
    return api(f"{event}/issue-requests/{key}", user)


def finished(event, user, key):
    return until(lambda: (r := receipt(event, user, key))[0] == 200 and r[1]["data"])


def wait_for_results(event, count):
    until(lambda: int(sql(f"SELECT COUNT(*) FROM issue_request WHERE coupon_id={event}")) == count, 150)


def db_winners(event):
    result = sql(
        f"SELECT user_id,allocation_id FROM issued_coupon WHERE coupon_id={event}"
    )
    return {
        (int(user), aid)
        for user, aid in (line.split("\t") for line in result.splitlines())
    }


def check_final(event, expected, remaining):
    until(lambda: db_winners(event) == expected)
    assert int(sql(f"SELECT issued_quantity FROM coupon WHERE id={event}")) == len(
        expected
    )
    assert int(
        sql(f"SELECT COUNT(*) FROM issued_coupon WHERE coupon_id={event}")
    ) == len(expected)
    until(lambda: api(f"{event}/stock")[1]["data"]["remaining"] == remaining)


def concurrency():
    for people, stock, winners, other in [(range(1, 1001), 100, 100, "CLOSED"), ([7]*100, 100, 1, "DUPLICATE")]:
        event = campaign(stock)
        compose("stop", "worker")
        try:
            rows = asyncio.run(burst(event, people))
            assert all(r[1] == 202 and r[2]["data"]["status"] == "PROCESSING" for r in rows), collections.Counter(r[1] for r in rows)
            received = {(u, b["data"]["requestId"]) for u, _, b, _ in rows}
            assert len(received) == len(people) and not db_winners(event)
        finally:
            compose("start", "worker")
        wait_for_results(event, len(received))
        ordered = [r.split() for r in sql(f"""SELECT user_id,request_id,state,source_partition
            FROM issue_request WHERE coupon_id={event} ORDER BY source_offset""").splitlines()]
        assert len({p for _, _, _, p in ordered}) == 1
        assert {(int(u), k) for u,k,_,_ in ordered} == received
        assert [r[2] for r in ordered] == ["ISSUED"]*winners + [other]*(len(rows)-winners)
        actual = db_winners(event)
        assert {u for u,_ in actual} == {int(r[0]) for r in ordered[:winners]}
        check_final(event, actual, stock-winners)
        print(f"PASS {len(rows)} HTTP receipts, first {winners} eligible issued in Kafka offset order, {len(rows)-winners} {other}", flush=True)


def redis_restart():
    event = campaign(1)
    compose("stop", "redis")
    try:
        accepted = issue(event, 1)
        assert accepted[0] == 202
        original = finished(event, 1, accepted[1]["data"]["requestId"])
        assert original["status"] == "ISSUED"
        excess = issue(event, 2)
        assert excess[0] == 202 and finished(event, 2, excess[1]["data"]["requestId"])["status"] == "CLOSED"
    finally:
        compose("start", "redis")
    assert api(f"{event}/stock")[1]["data"]["remaining"] == 0
    until(lambda: issue(event, 3)[0] == 409)
    assert issue(event, 1, original["requestId"]) == (200, {"success": True, "data": original, "message": None})
    assert len(db_winners(event)) == 1
    print("PASS Redis unavailable, authoritative DB limit and cached closure restored", flush=True)


def stock_contracts():
    event = campaign(1)
    key = uuid.uuid4().hex
    assert api(f"{event}/stock")[1]["data"]["remaining"] == 1
    assert any(row["coupon"]["id"] == event for row in api("available")[1]["data"])
    assert issue(event, 7, "bad key")[0] == 400
    assert issue(event, 0, key)[0] == 400
    assert api("-1/stock")[0] == 404
    assert issue(event, 7, key)[0] == 202
    won = finished(event, 7, key)
    assert won["status"] == "ISSUED" and won["issuedCouponId"]
    assert receipt(event, 8, key)[0] == 202
    until(lambda: issue(event, 7, "different")[0] == 409)
    assert issue(event, 7, key)[1]["data"] == won
    assert api(f"{event}/issue-status", 7)[1]["data"]["issuedCouponId"] == won["issuedCouponId"]
    assert api(f"{event}/stock")[1]["data"]["remaining"] == 0
    assert all(row["coupon"]["id"] != event for row in api("available")[1]["data"])
    assert api("users/7", 8)[0] == 403
    missing = issue(999999999, 7, key)
    assert missing[0] == 202 and finished(999999999, 7, key)["status"] == "NOT_FOUND"
    print("PASS receipt scope, replay after closure, stock and wallet ownership", flush=True)


def use_body(key, order=9001, amount=19999):
    return {"requestId": key, "orderId": order, "orderAmount": amount}


def submit(owned, user, data):
    assert api(f"{owned}/use", user, data, "POST")[0] == 202


def status(user, key):
    code, response = api("use-requests/" + key, user)
    if code == 503:
        return {"status": "UNAVAILABLE"}
    assert code == 200, response
    return response["data"]


def mint(user):
    event = campaign(1)
    result = api(f"{event}/issue", user, method="POST")
    assert result[0] == 202, result
    until(lambda: len(db_winners(event)) == 1)
    return int(sql(f"SELECT id FROM issued_coupon WHERE coupon_id={event}"))


def redemption():
    user = 7001
    owned = mint(user)
    key = uuid.uuid4().hex
    wallet = next(row for row in api(f"users/{user}/usable", user)[1]["data"] if row["issuedCouponId"] == owned)
    assert all(datetime.fromisoformat(wallet[field]).tzinfo is None for field in ("issuedAt", "expiredAt"))
    assert wallet["usedAt"] is None
    original = use_body(key)
    submit(owned, user, original)
    submit(owned, user, original)
    submit(owned, user, use_body(key, amount=25000))
    until(lambda: status(user, key)["status"] == "USED")
    result = status(user, key)
    assert all(datetime.fromisoformat(result[field]).tzinfo is None for field in ("acceptedAt", "usedAt"))
    assert (result["discountAmount"], result["orderAmount"], result["finalAmount"]) == (
        2999,
        19999,
        17000,
    ), result
    assert (
        int(
            sql(
                f"SELECT COUNT(*) FROM coupon_usage_history WHERE issued_coupon_id={owned}"
            )
        )
        == 1
    )
    other = uuid.uuid4().hex
    submit(owned, user, use_body(other, 9002))
    until(lambda: status(user, other).get("reason") == "ALREADY_USED")
    assert all(
        row["issuedCouponId"] != owned
        for row in api(f"users/{user}/usable", user)[1]["data"]
    )
    wallet = api(f"users/{user}", user)
    assert any(row["issuedCouponId"] == owned and row["status"] == "USED" for row in wallet[1]["data"])
    assert api(f"users/{user}/usable;view=mobile", user) == wallet
    print(
        "PASS use replay, conflicting amount, discount, second order and lists",
        flush=True,
    )


def database_outage():
    user = 7002
    owned = mint(user)
    event = int(sql(f"SELECT coupon_id FROM issued_coupon WHERE id={owned}"))
    key = uuid.uuid4().hex
    until(lambda: redis("GET", f"coupon:closed:{event}") == "SOLD_OUT")
    compose("stop", "mysql")
    try:
        compose("restart", "api")
        until(lambda: api(f"{owned}/use", user, use_body(key), "POST")[0] == 202, 100)
        assert api(f"users/{user}", user)[0] == 503
        assert api(f"{event}/stock")[0] == 200
        before = kafka_offsets("coupon.issue.requests")
        assert len(before) == 2
        for visitor in range(8100, 8200):
            code, body = api(f"{event}/issue?newOnly=true", visitor, method="POST", request_id="fresh-while-db-down")
            assert code == 409 and body["message"] == "마감된 행사입니다."
        assert kafka_offsets("coupon.issue.requests") == before
        assert api(f"{event}/issue-status", user) == (
            503,
            {"success": False, "data": None, "message": "일시적으로 처리할 수 없습니다."},
        )
    finally:
        compose("start", "mysql")
    until(lambda: status(user, key)["status"] == "USED", 120)
    assert (
        int(
            sql(
                f"SELECT COUNT(*) FROM coupon_usage_history WHERE issued_coupon_id={owned}"
            )
        )
        == 1
    )
    print("PASS MySQL down: use accepted; 100 fresh closed applications rejected with 0 new Kafka records", flush=True)


def kafka_offsets(topic, when="latest"):
    value = compose(
        "exec",
        "-T",
        "kafka",
        "/opt/kafka/bin/kafka-get-offsets.sh",
        "--bootstrap-server",
        "localhost:29092",
        "--topic",
        topic,
        "--time",
        when,
    )
    return {
        int(parts[1]): int(parts[2])
        for line in value.splitlines()
        if (parts := line.split(":"))[0] == topic
    }


def lost_ack():
    event = campaign(3)
    key = uuid.uuid4().hex
    compose("stop", "worker")
    try:
        for _ in range(2):
            assert issue(event, 7, key)[0] == 202
        assert issue(event, 7, "second-attempt")[0] == 202
        assert receipt(event, 7, key)[0] == 202
    finally:
        compose("start", "worker")
    won = finished(event, 7, key)
    assert won["status"] == "ISSUED"
    duplicate = finished(event, 7, "second-attempt")
    assert duplicate["status"] == "DUPLICATE"
    assert duplicate["issuedCouponId"] == won["issuedCouponId"]
    assert sql(f"""SELECT expired_at = TIMESTAMPADD(DAY, c.valid_days, issued_at)
        FROM issued_coupon i JOIN coupon c ON c.id=i.coupon_id
        WHERE i.id={won['issuedCouponId']}""") == "1"
    assert len(db_winners(event)) == 1
    until(lambda: api(f"{event}/stock")[1]["data"]["remaining"] == 2)
    assert issue(event, 7, key)[0] == 202
    assert finished(event, 7, key) == won
    print("PASS lost HTTP receipt, replay and independent duplicate application", flush=True)


def expiry_and_lock():
    user = 7100
    owned = mint(user)
    key = uuid.uuid4().hex
    before_expiry = use_body(key)
    compose("stop", "worker")
    try:
        submit(owned, user, before_expiry)
        # Move only this fixture's expiry between its first record and its duplicate.
        time.sleep(0.05)
        sql(f"UPDATE issued_coupon SET expired_at=UTC_TIMESTAMP(3) WHERE id={owned}")
        submit(owned, user, before_expiry)
    finally:
        compose("start", "worker")
    until(lambda: status(user, key)["status"] == "USED")
    assert sql(f"SELECT used_at<expired_at FROM issued_coupon WHERE id={owned}") == "1"
    locked = mint(user)
    lock_name = "verify_" + uuid.uuid4().hex
    stmt = (
        f"START TRANSACTION; SELECT id FROM issued_coupon WHERE id={locked} FOR UPDATE; "
        f"SELECT GET_LOCK('{lock_name}',0); DO SLEEP(10); ROLLBACK;"
    )
    with subprocess.Popen(
        [
            "docker",
            "compose",
            "-p",
            PROJECT,
            "exec",
            "-T",
            "mysql",
            "sh",
            "-c",
            'MYSQL_PWD="$MYSQL_PASSWORD" exec mysql -u "$MYSQL_USER" "$MYSQL_DATABASE"',
        ],
        stdin=subprocess.PIPE,
        stdout=subprocess.DEVNULL,
        env=ENV,
        cwd=ROOT,
        text=True,
    ) as holder:
        holder.stdin.write(stmt)
        holder.stdin.close()
        until(lambda: sql(f"SELECT IS_USED_LOCK('{lock_name}') IS NOT NULL") == "1")
        contender = uuid.uuid4().hex
        submit(locked, user, use_body(contender))
        until(lambda: status(user, contender).get("reason") == "COUPON_BUSY", 8)
        assert holder.poll() is None
    assert sql(f"SELECT status FROM issued_coupon WHERE id={locked}") == "ISSUED"
    print(
        "PASS original Kafka time across expiry, fail-fast row lock without later auto-use",
        flush=True,
    )


def admin(path="", body=None, operator="ops-1", method="POST"):
    conn = http.client.HTTPConnection("127.0.0.1", PORT, timeout=25)
    try:
        headers = {"Content-Type": "application/json"}
        if operator is not None:
            headers["X-Operator-Id"] = operator
        conn.request(method, "/admin/coupons/failed" + path, None if body is None else json.dumps(body), headers)
        res = conn.getresponse()
        return res.status, json.loads(res.read())
    finally:
        conn.close()


@contextmanager
def broken_applicants(event, *users):
    """Storing a coupon for these users fails while the rest of the database stays healthy."""
    name = f"test_broken_{event}"
    sql(f"""ALTER TABLE issued_coupon ADD CONSTRAINT {name}
        CHECK (coupon_id <> {event} OR user_id NOT IN ({','.join(map(str, users))}))""")
    try:
        yield
    finally:
        sql(f"ALTER TABLE issued_coupon DROP CHECK {name}")


def seats(event):
    return [int(n) for n in sql(f"""SELECT issued_quantity,held_quantity,forfeited_quantity
        FROM coupon WHERE id={event}""").split()]


def held(event, user, key):
    until(lambda: receipt(event, user, key)[1]["data"]["status"] == "HELD")
    assert receipt(event, user, key)[0] == 202
    return int(sql(f"""SELECT j.id FROM recovery_job j JOIN issue_request r ON j.topic='coupon.issue.requests'
        AND j.partition_id=r.source_partition AND j.record_offset=r.source_offset AND j.holds_seat
        WHERE r.coupon_id={event} AND r.user_id={user} AND r.request_id='{key}'"""))


def job_state(job):
    return sql(f"SELECT state FROM recovery_job WHERE id={job}")


def audits(job):
    return int(sql(f"SELECT COUNT(*) FROM admin_audit_log WHERE recovery_job_id={job}"))


def click_together(job, actions):
    """Every operator is ready before the first request leaves."""
    ready = threading.Barrier(len(actions))

    def click(numbered):
        number, action = numbered
        ready.wait()
        return admin(f"/{job}/{action}", {"reason": "동시 처리 시험"}, f"ops-{number}")[0]

    with ThreadPoolExecutor(len(actions)) as pool:
        return list(pool.map(click, enumerate(actions)))


def hold_last_seat():
    event = campaign(1)
    with broken_applicants(event, 90001):
        assert issue(event, 90001, "first")[0] == 202
        assert issue(event, 90002, "second")[0] == 202
        job = held(event, 90001, "first")
        assert finished(event, 90002, "second")["status"] == "CLOSED"
        assert seats(event) == [0, 1, 0] and not db_winners(event)
        assert api(f"{event}/stock")[1]["data"]["remaining"] == 0
        # Closing the campaign must not hide the pending result from its owner.
        until(lambda: issue(event, 90003)[0] == 409)
        again = issue(event, 90001, "first")
        assert again[0] == 202 and again[1]["data"]["status"] == "HELD"
        listed = [row for row in admin(f"?afterId={job - 1}&limit=1", method="GET")[1]["data"]]
        assert listed[0]["id"] == job and listed[0]["holdsSeat"] and listed[0]["state"] == "WAITING", listed
        compose("kill", "-s", "SIGKILL", "worker")
        compose("start", "worker")
        # The cause is still there, so the requested attempt fails and comes back to the operator.
        assert admin(f"/{job}/retry", {"reason": "원인 수정 전 확인"})[0] == 202
        until(lambda: job_state(job) == "MANUAL")
        assert seats(event) == [0, 1, 0] and audits(job) == 1
        compose("stop", "worker")
    try:
        answers = click_together(job, ["retry"] * 10)
        assert sorted(answers) == [202] + [409] * 9, answers
        assert job_state(job) == "READY" and audits(job) == 2
    finally:
        compose("start", "worker")
    assert finished(event, 90001, "first")["status"] == "ISSUED"
    assert seats(event) == [1, 0, 0]
    winners = db_winners(event)
    assert {user for user, _ in winners} == {90001}
    check_final(event, winners, 0)
    assert job_state(job) == "DONE"
    assert admin(f"/{job}/retry", {"reason": "완료 후"})[0] == admin(f"/{job}/reject", {"reason": "완료 후"})[0] == 409
    assert audits(job) == 2
    print("PASS last seat held through worker SIGKILL, 10 simultaneous retries: 1 accepted, 9 conflicts, 1 audit row", flush=True)


def hold_rejection():
    event = campaign(3)
    with broken_applicants(event, 1):
        assert issue(event, 1, "first")[0] == 202
        assert issue(event, 2, "first")[0] == 202
        job = held(event, 1, "first")
        assert finished(event, 2, "first")["status"] == "ISSUED"
        # Another request ID must not take a second seat.
        assert issue(event, 1, "another")[0] == 202
        other = finished(event, 1, "another")
        assert other["status"] == "DUPLICATE" and other["issuedCouponId"] is None
        assert seats(event) == [1, 1, 0]
        assert admin(f"/{job}/reject", {"reason": " "})[0] == 400
        assert admin(f"/{job}/reject", {"reason": "사유"}, operator=None)[0] == 400
        assert admin("/999999999/reject", {"reason": "사유"})[0] == 404
        answers = click_together(job, ["reject"] * 10)
        assert sorted(answers) == [200] + [409] * 9 and audits(job) == 1, answers
    assert finished(event, 1, "first")["status"] == "REJECTED"
    assert seats(event) == [1, 0, 0]
    for user in (3, 4, 5):
        assert issue(event, user, "later")[0] == 202
    assert [finished(event, user, "later")["status"] for user in (3, 4, 5)] == ["ISSUED", "ISSUED", "CLOSED"]
    check_final(event, db_winners(event), 0)

    full = campaign(1)
    with broken_applicants(full, 1):
        assert issue(full, 1, "first")[0] == 202
        assert issue(full, 2, "second")[0] == 202
        job = held(full, 1, "first")
        assert finished(full, 2, "second")["status"] == "CLOSED"
    assert admin(f"/{job}/reject", {"reason": "부정 신청"})[0] == 200
    assert seats(full) == [0, 0, 1] and not db_winners(full)
    until(lambda: issue(full, 3)[0] == 409)
    assert api(f"{full}/stock")[1]["data"]["remaining"] == 0
    print("PASS rejection reopens a seat only while nobody was turned away, 10 simultaneous rejections: 1 accepted", flush=True)


def hold_retry_or_reject():
    for _ in range(5):
        event = campaign(1)
        with broken_applicants(event, 1):
            assert issue(event, 1, "first")[0] == 202
            job = held(event, 1, "first")
            compose("stop", "worker")
        try:
            answers = click_together(job, ["retry", "reject"] * 5)
            assert sorted(answers)[1:] == [409] * 9 and audits(job) == 1, answers
        finally:
            compose("start", "worker")
        result = finished(event, 1, "first")["status"]
        assert (result, seats(event)) in [("ISSUED", [1, 0, 0]), ("REJECTED", [0, 0, 1])], result
        assert len(db_winners(event)) == seats(event)[0]
    print("PASS simultaneous retry and rejection: exactly one decision in 5 rounds", flush=True)


def hold_load():
    event = campaign(100)
    compose("stop", "worker")
    try:
        # These twenty are first in line by construction. Two of them cannot be stored.
        for user in range(1, 21):
            assert issue(event, user, f"early-{user}")[0] == 202
        rows = asyncio.run(burst(event, range(21, 1001)))
        assert all(row[1] == 202 for row in rows)
        with broken_applicants(event, 5, 12):
            compose("start", "worker")
            wait_for_results(event, 1000)
            assert seats(event) == [98, 2, 0]
            jobs = [held(event, 5, "early-5"), held(event, 12, "early-12")]
            assert api(f"{event}/stock")[1]["data"]["remaining"] == 0
    finally:
        compose("start", "worker")
    for job in jobs:
        assert admin(f"/{job}/retry", {"reason": "원인 수정"})[0] == 202
    until(lambda: seats(event) == [100, 0, 0])
    ordered = [row.split() for row in sql(f"""SELECT user_id,state FROM issue_request
        WHERE coupon_id={event} ORDER BY source_offset""").splitlines()]
    assert [state for _, state in ordered] == ["ISSUED"] * 100 + ["CLOSED"] * 900
    winners = db_winners(event)
    assert {user for user, _ in winners} == {int(user) for user, _ in ordered[:100]}
    check_final(event, winners, 0)
    print("PASS 1000 applicants with 2 failures: 98 issued + 2 held, then exactly the first 100 in Kafka order", flush=True)


def hold_schedule():
    event = campaign(1)
    with broken_applicants(event, 1):
        assert issue(event, 1, "first")[0] == 202
        job = held(event, 1, "first")
        for expected, delay in [(1, 300), (2, 900), (3, None)]:
            # Advance the test fixture's scheduled date; production delays are unchanged.
            sql(f"UPDATE recovery_job SET next_attempt=UTC_TIMESTAMP(3) WHERE id={job}")
            until(lambda expected=expected: sql(f"SELECT attempts FROM recovery_job WHERE id={job}") == str(expected))
            if delay:
                seconds = int(sql(f"""SELECT TIMESTAMPDIFF(SECOND,UTC_TIMESTAMP(3),next_attempt)
                    FROM recovery_job WHERE id={job}"""))
                assert delay - 20 <= seconds <= delay, seconds
        assert job_state(job) == "MANUAL"
    assert admin(f"/{job}/retry", {"reason": "원인 수정"})[0] == 202
    assert finished(event, 1, "first")["status"] == "ISSUED"
    partition, offset = map(int, sql(f"SELECT partition_id,record_offset FROM recovery_job WHERE id={job}").split())
    until(lambda: kafka_offsets("coupon.issue.requests", "earliest")[partition] > offset, 75)
    print("PASS automatic retries at 1, 5 and 15 minutes, operator retry, log prefix cleanup", flush=True)


def unreadable():
    event = campaign(3)
    assert issue(event, 1, "before")[0] == 202
    assert finished(event, 1, "before")["status"] == "ISSUED"
    compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-console-producer.sh", "--bootstrap-server",
            "localhost:29092", "--topic", "coupon.issue.requests", "--property", "parse.key=true",
            input_text=f"{event}\t{{broken\n")
    assert issue(event, 2, "after")[0] == 202
    assert finished(event, 2, "after")["status"] == "ISSUED"
    job, state, seat, payload, partition, offset = until(lambda: sql(f"""SELECT id,state,holds_seat,payload,
        partition_id,record_offset FROM recovery_job WHERE event_key='{event}' AND topic='coupon.issue.requests'""").split())
    around = [int(n) for n in sql(f"""SELECT source_offset FROM issue_request WHERE coupon_id={event}
        AND source_partition={partition} ORDER BY source_offset""").splitlines()]
    assert around[0] < int(offset) < around[1], (around, offset)
    assert (state, seat, payload) == ("MANUAL", "0", "{broken") and seats(event) == [2, 0, 0]
    assert admin(f"/{job}/retry", {"reason": "재처리 불가"})[0] == 409
    assert admin(f"/{job}/reject", {"reason": "확인 완료"})[0] == 200
    assert seats(event) == [2, 0, 0] and job_state(job) == "REJECTED"
    print("PASS unreadable record kept with its original text, later applicants on the same partition issued", flush=True)


def usage_rollback():
    user = 7300
    owned = mint(user)
    key = uuid.uuid4().hex
    # Force the final history INSERT to fail after the state UPDATE in this isolated coupon.
    sql(f"""INSERT INTO coupon_usage_history(issued_coupon_id,user_id,order_id,order_amount,discount_amount,used_at)
        VALUES({owned},{user},111,1000,150,UTC_TIMESTAMP(3))""")
    submit(owned, user, use_body(key))
    job = int(
        until(
            lambda: sql(f"SELECT id FROM recovery_job WHERE event_key='{user}/{key}'"),
            60,
        )
    )
    assert sql(f"SELECT status FROM issued_coupon WHERE id={owned}") == "ISSUED"
    assert status(user, key)["status"] == "PROCESSING"
    sql(
        f"DELETE FROM coupon_usage_history WHERE issued_coupon_id={owned} AND order_id=111; "
        f"UPDATE recovery_job SET next_attempt=UTC_TIMESTAMP(3) WHERE id={job}"
    )
    until(lambda: status(user, key)["status"] == "USED")
    assert (
        sql(f"SELECT order_id FROM coupon_usage_history WHERE issued_coupon_id={owned}")
        == "9001"
    )
    print(
        "PASS usage history failure rolled back coupon state; same request repaired once",
        flush=True,
    )


def two_orders():
    from concurrent.futures import ThreadPoolExecutor

    user = 7400
    owned = mint(user)
    keys = [uuid.uuid4().hex for _ in range(2)]
    with ThreadPoolExecutor(max_workers=2) as threads:
        tasks = [
            threads.submit(submit, owned, user, use_body(key, order=8100 + i))
            for i, key in enumerate(keys)
        ]
        for task in tasks:
            task.result()
    until(lambda: all(status(user, k)["status"] in ("USED", "REJECTED") for k in keys))
    outcomes = [status(user, k) for k in keys]
    assert sum(r["status"] == "USED" for r in outcomes) == 1, outcomes
    rejected = next(r for r in outcomes if r["status"] == "REJECTED")
    assert rejected["reason"] in ("ALREADY_USED", "COUPON_BUSY")
    assert (
        sql(f"SELECT COUNT(*) FROM coupon_usage_history WHERE issued_coupon_id={owned}")
        == "1"
    )
    print("PASS two concurrent orders redeeming one owned coupon", flush=True)


def issue_boundary():
    event = campaign(3)
    compose("stop", "worker")
    try:
        assert issue(event, 61, "before-end")[0] == 202
        time.sleep(0.1)
        sql(f"UPDATE coupon SET end_date=UTC_TIMESTAMP(3) WHERE id={event}")
        time.sleep(0.1)
        assert issue(event, 62, "after-end")[0] == 202
    finally:
        compose("start", "worker")
    assert finished(event, 61, "before-end")["status"] == "ISSUED"
    assert finished(event, 62, "after-end")["status"] == "CLOSED"
    assert sql(f"""SELECT COUNT(*) FROM issue_request r JOIN coupon c ON c.id=r.coupon_id
        WHERE c.id={event} AND ((r.state='ISSUED' AND r.accepted_at<c.end_date)
        OR (r.state='CLOSED' AND r.accepted_at>=c.end_date))""") == "2"
    print("PASS first Kafka append time on both sides of deadline with worker paused", flush=True)


def cleanup_gap():
    user = 7500
    owned = mint(user)
    key = uuid.uuid4().hex
    sql(f"""INSERT INTO coupon_usage_history(issued_coupon_id,user_id,order_id,order_amount,discount_amount,used_at)
        VALUES({owned},{user},111,1000,150,UTC_TIMESTAMP(3))""")
    before = kafka_offsets("coupon.use")
    # Hold the DLT-to-MySQL handoff open while the normal group advances beyond the hole.
    with subprocess.Popen(
        [
            "docker",
            "compose",
            "-p",
            PROJECT,
            "exec",
            "-T",
            "mysql",
            "sh",
            "-c",
            'MYSQL_PWD="$MYSQL_PASSWORD" exec mysql --unbuffered -N -B -u "$MYSQL_USER" "$MYSQL_DATABASE"',
        ],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        cwd=ROOT,
        env=ENV,
        text=True,
    ) as holder:
        try:
            holder.stdin.write("LOCK TABLES recovery_job WRITE; SELECT 'READY';\n")
            holder.stdin.flush()
            assert holder.stdout.readline().strip() == "READY"
            submit(owned, user, use_body(key))
            after = kafka_offsets("coupon.use")
            (partition,) = [p for p in after if after[p] == before[p] + 1]
            hole = before[partition]
            # These requests are rejected by business validation but do have committed outcomes.
            for _ in range(32):
                other = uuid.uuid4().hex
                submit(owned, user, use_body(other, amount=1))
                if kafka_offsets("coupon.use")[partition] > hole + 1:
                    break
            proof = f"SELECT COUNT(*) FROM processed_record WHERE topic='coupon.use' AND partition_id={partition}"
            until(lambda: int(sql(proof + f" AND record_offset>{hole}")) > 0)
            assert sql(proof + f" AND record_offset={hole}") == "0"
            until(lambda: kafka_offsets("coupon.use", "earliest")[partition] == hole)
        finally:
            holder.stdin.write("UNLOCK TABLES;\n")
            holder.stdin.close()
    until(lambda: kafka_offsets("coupon.use", "earliest")[partition] > hole + 1)
    job = sql(f"SELECT id FROM recovery_job WHERE event_key='{user}/{key}'")
    assert job
    sql(
        f"DELETE FROM coupon_usage_history WHERE issued_coupon_id={owned} AND order_id=111; "
        f"UPDATE recovery_job SET next_attempt=UTC_TIMESTAMP(3) WHERE id={int(job)}"
    )
    until(lambda: status(user, key)["status"] == "USED")
    print(
        "PASS live Kafka deletion stopped at unconfirmed offset, resumed after DB handoff",
        flush=True,
    )


def restart_all():
    event = campaign(5)
    initial = asyncio.run(burst(event, [1, 2]))
    assert all(r[1] == 202 for r in initial)
    wait_for_results(event, 2)
    expected = db_winners(event)
    check_final(event, expected, 3)
    owned = int(
        sql(f"SELECT id FROM issued_coupon WHERE coupon_id={event} AND user_id=1")
    )
    key = uuid.uuid4().hex
    compose("stop", "worker")
    reserved = api(f"{event}/issue", user=3, method="POST")
    assert reserved[0] == 202
    third = reserved[1]["data"]["requestId"]
    submit(owned, 1, use_body(key))
    assert status(1, key)["status"] == "UNKNOWN"
    compose("down")
    compose("up", "-d", "--no-build")
    until(lambda: api(f"{event}/stock")[0] == 200, 120)
    assert finished(event, 3, third)["status"] == "ISSUED"
    assert expected.issubset(db_winners(event))
    check_final(event, db_winners(event), 2)
    until(lambda: status(1, key)["status"] == "USED")
    submitted = api(f"{event}/issue", user=4, method="POST")
    assert submitted[0] == 202, submitted
    assert finished(event, 4, submitted[1]["data"]["requestId"])["status"] == "ISSUED"
    check_final(event, db_winners(event), 1)
    print(
        "PASS recreation of five containers with original volumes and no stock reset",
        flush=True,
    )


def use_load():
    event = campaign(1000)
    users = range(11001, 12001)
    rows = asyncio.run(burst(event, users))
    assert all(r[1] == 202 for r in rows)
    wait_for_results(event, len(users))
    allocated = db_winners(event)
    assert len(allocated) == 1000
    check_final(event, allocated, 0)
    records = sql(f"SELECT user_id,id FROM issued_coupon WHERE coupon_id={event}")
    inputs = {}
    for row in records.splitlines():
        user, owned = map(int, row.split())
        inputs[user] = (owned, uuid.uuid4().hex)
    start = time.perf_counter()
    replies = asyncio.run(burst(event, users, inputs))
    assert all(
        code == 202 and body["data"]["requestId"] == inputs[user][1]
        for user, code, body, _ in replies
    )
    latency = sorted(r[3] for r in replies)[949]
    query = f"""SELECT u.user_id,i.id,u.request_id FROM issued_coupon i
        JOIN use_request u ON u.issued_coupon_id=i.id
        JOIN coupon_usage_history h ON h.issued_coupon_id=i.id AND h.user_id=u.user_id
        WHERE i.coupon_id={event} AND i.status='USED' AND u.state='USED' AND h.discount_amount=2999"""
    expected = {(user, owned, key) for user, (owned, key) in inputs.items()}

    def complete():
        current = {
            (int(user), int(owned), key)
            for user, owned, key in (row.split() for row in sql(query).splitlines())
        }
        return current == expected

    until(complete)
    print(
        f"PASS 1000 concurrent redemptions: 1000 receipts and histories, p95 {latency:.0f} ms, final observed {time.perf_counter() - start:.2f}s",
        flush=True,
    )


def use_offset_replay():
    user = 7600
    owned = mint(user)
    key = uuid.uuid4().hex
    compose("stop", "worker")
    try:
        submit(owned, user, use_body(key))
    finally:
        compose("start", "worker")
    until(lambda: status(user, key)["status"] == "USED")
    original = status(user, key)
    partition, offset = map(
        int,
        sql(
            f"SELECT source_partition,source_offset FROM use_request WHERE user_id={user} AND request_id='{key}'"
        ).split(),
    )
    compose("stop", "worker")
    try:
        assert kafka_offsets("coupon.use", "earliest")[partition] <= offset
        # Recreate the durable state of a missing consumer commit after the DB commit.
        reset_result = compose(
            "exec",
            "-T",
            "kafka",
            "/opt/kafka/bin/kafka-consumer-groups.sh",
            "--bootstrap-server",
            "localhost:29092",
            "--group",
            "coupon-redemption",
            "--topic",
            f"coupon.use:{partition}",
            "--reset-offsets",
            "--to-offset",
            str(offset),
            "--execute",
        )
        assert re.search(
            rf"coupon-redemption\s+coupon\.use\s+{partition}\s+{offset}\b", reset_result
        ), reset_result
    finally:
        compose("start", "worker")
    until(lambda: kafka_offsets("coupon.use", "earliest")[partition] > offset)
    assert status(user, key) == original
    assert (
        sql(f"SELECT COUNT(*) FROM coupon_usage_history WHERE issued_coupon_id={owned}")
        == "1"
    )
    print(
        "PASS replay from original Kafka offset after committed MySQL use", flush=True
    )


def broker_outage():
    user = 7700
    owned = mint(user)
    event = campaign(1)
    key = uuid.uuid4().hex
    compose("stop", "kafka")
    try:
        assert issue(event, user, key)[0] == 503
        assert api(f"{owned}/use", user, use_body(key), "POST")[0] == 503
        assert status(user, key)["status"] == "UNKNOWN"
    finally:
        compose("start", "kafka")
    until(lambda: len(kafka_offsets("coupon.issue.requests")) == 2, 120)
    until(lambda: issue(event, user, key)[0] in (200, 202), 60)
    assert finished(event, user, key)["status"] == "ISSUED"
    submit(owned, user, use_body(key))
    until(lambda: status(user, key)["status"] == "USED")
    assert (
        sql(f"SELECT COUNT(*) FROM coupon_usage_history WHERE issued_coupon_id={owned}")
        == "1"
    )
    print(
        "PASS broker outage: unacknowledged issue/use retried with the same request",
        flush=True,
    )


def remembered_cleanup():
    user = 7800
    owned = mint(user)
    key = uuid.uuid4().hex
    compose("stop", "worker")
    try:
        submit(owned, user, use_body(key))
    finally:
        compose("start", "worker")
    until(lambda: status(user, key)["status"] == "USED")
    compose("stop", "worker")
    try:
        partition, offset = map(
            int,
            sql(
                f"SELECT source_partition,source_offset FROM use_request WHERE user_id={user} AND request_id='{key}'"
            ).split(),
        )
        start = kafka_offsets("coupon.use", "earliest")[partition]
        assert start <= offset
        # Model the persisted MySQL state after cleanup, with older records visible on the broker.
        # Verify every outstanding receipt before replacing the detailed rows with a checkpoint.
        columns = f"topic='coupon.use' AND partition_id={partition}"
        confirmed = int(
            sql(
                f"SELECT COALESCE(MAX(confirmed_before),0) FROM kafka_cleanup_progress WHERE {columns}"
            )
        )
        begin = max(start, confirmed)
        count = int(
            sql(
                f"SELECT COUNT(*) FROM processed_record WHERE {columns} AND record_offset BETWEEN {begin} AND {offset}"
            )
        )
        assert count == max(0, offset + 1 - begin)
        sql(f"""START TRANSACTION;
            INSERT INTO kafka_cleanup_progress(topic,partition_id,confirmed_before) VALUES('coupon.use',{partition},{offset + 1})
            ON DUPLICATE KEY UPDATE confirmed_before=GREATEST(confirmed_before,{offset + 1});
            DELETE FROM processed_record WHERE {columns} AND record_offset<={offset};
            COMMIT;""")
    finally:
        compose("start", "worker")
    until(lambda: kafka_offsets("coupon.use", "earliest")[partition] > offset)
    assert (
        sql(f"SELECT COUNT(*) FROM coupon_usage_history WHERE issued_coupon_id={owned}")
        == "1"
    )
    print(
        "PASS Kafka cleanup resumed from durable MySQL checkpoint with old records visible",
        flush=True,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    tests = {
        "concurrency": concurrency,
        "contracts": stock_contracts,
        "redis": redis_restart,
        "use": redemption,
        "mysql": database_outage,
        "ack": lost_ack,
        "expiry-lock": expiry_and_lock,
        "use-rollback": usage_rollback,
        "two-orders": two_orders,
        "period": issue_boundary,
        "hold": hold_last_seat,
        "hold-reject": hold_rejection,
        "hold-race": hold_retry_or_reject,
        "hold-load": hold_load,
        "hold-schedule": hold_schedule,
        "unreadable": unreadable,
        "cleanup-gap": cleanup_gap,
        "restart": restart_all,
        "use-load": use_load,
        "use-replay": use_offset_replay,
        "kafka": broker_outage,
        "cleanup-restart": remembered_cleanup,
    }
    parser.add_argument("scenarios", nargs="*", help=", ".join(tests))
    args = parser.parse_args()
    if not re.fullmatch(r"coupon-it-[a-z0-9-]+", PROJECT):
        parser.error("use a dedicated coupon-it-* Compose project")
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    resource.setrlimit(
        resource.RLIMIT_NOFILE,
        (max(soft, min(4096, hard)) if hard > 0 else max(soft, 4096), hard),
    )
    until(lambda: api("1/stock")[0] == 200, 120)
    for name in args.scenarios or tests:
        if name not in tests:
            parser.error(f"unknown scenario {name}")
        tests[name]()


if __name__ == "__main__":
    main()
