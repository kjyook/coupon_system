package coupon;

import org.apache.kafka.common.utils.Utils;
import org.springframework.context.annotation.Profile;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.time.LocalDateTime;

@Service
@Profile("worker")
class Fulfillment {
    private final JdbcTemplate db;
    private final CouponRepository coupons;
    private final Messaging messages;

    Fulfillment(JdbcTemplate db, CouponRepository coupons, Messaging messages) {
        this.db = db;
        this.coupons = coupons;
        this.messages = messages;
    }

    // Bind the first append time and inputs before a record can leave its original partition.
    @Transactional
    public void registerUse(Events.Message message) {
        Events.Use use = messages.read(message.value(), Events.Use.class);
        if (use == null
                || use.userId() <= 0
                || use.issuedCouponId() <= 0
                || use.orderId() <= 0
                || use.orderAmount() <= 0
                || use.requestId() == null
                || !use.requestId().matches("[a-zA-Z0-9_-]{1,64}"))
            throw new IllegalArgumentException("잘못된 사용 요청");
        int expectedPartition =
                Utils.toPositive(Utils.murmur2(use.key().getBytes(StandardCharsets.UTF_8))) % 2;
        if (!use.key().equals(message.key()) || message.partition() != expectedPartition)
            throw new IllegalArgumentException("사용 요청 파티션 또는 키 불일치");
        db.update(
                """
                INSERT INTO use_request(user_id, request_id, issued_coupon_id, order_id, order_amount,
                                        accepted_at, source_partition, source_offset)
                VALUES(?,?,?,?,?,?,?,?) ON DUPLICATE KEY UPDATE request_id=use_request.request_id
                """,
                use.userId(),
                use.requestId(),
                use.issuedCouponId(),
                use.orderId(),
                use.orderAmount(),
                Events.utc(message.acceptedMs()),
                message.partition(),
                message.offset());
    }

    @Transactional
    public void finish(Events.Message message) {
        switch (message.topic()) {
            case Events.ISSUE -> issue(messages.read(message.value(), Events.Allocation.class));
            case Events.USE -> redeem(messages.read(message.value(), Events.Use.class));
            default -> throw new IllegalArgumentException("알 수 없는 원본 토픽");
        }
        markStored(message);
    }

    void markStored(Events.Message message) {
        db.update(
                """
                INSERT INTO processed_record(topic,partition_id,record_offset) VALUES(?,?,?)
                ON DUPLICATE KEY UPDATE record_offset=processed_record.record_offset
                """,
                message.topic(),
                message.partition(),
                message.offset());
    }

    private void issue(Events.Allocation job) {
        var campaign =
                db.queryForMap(
                        "SELECT valid_days FROM coupon WHERE id=? FOR UPDATE", job.couponId());
        var previous =
                db.queryForList(
                        "SELECT allocation_id FROM issued_coupon WHERE coupon_id=? AND user_id=?",
                        String.class,
                        job.couponId(),
                        job.userId());
        if (!previous.isEmpty()) {
            if (!previous.get(0).equals(job.allocationId()))
                throw new IllegalStateException("배정 번호 불일치");
            return;
        }
        LocalDateTime issued = db.queryForObject("SELECT UTC_TIMESTAMP(3)", LocalDateTime.class);
        int days = ((Number) campaign.get("valid_days")).intValue();
        db.update(
                """
                INSERT INTO issued_coupon(coupon_id,user_id,allocation_id,status,issued_at,expired_at)
                VALUES(?,?,?,'ISSUED',?,?)
                """,
                job.couponId(),
                job.userId(),
                job.allocationId(),
                issued,
                issued.plusDays(days));
        int changed =
                db.update(
                        """
                        UPDATE coupon SET status=IF(issued_quantity+1=total_quantity,'EXHAUSTED',status),
                            issued_quantity=issued_quantity+1 WHERE id=? AND issued_quantity<total_quantity
                        """,
                        job.couponId());
        if (changed != 1) throw new IllegalStateException("발급 한도 불일치");
    }

    private record Registered(
            long coupon, long order, long amount, LocalDateTime accepted, String state) {}

    private record Owned(
            long campaign, long user, String state, LocalDateTime issued, LocalDateTime expires) {}

    private void redeem(Events.Use use) {
        var request =
                db.queryForObject(
                        """
                        SELECT * FROM use_request WHERE user_id=? AND request_id=? FOR UPDATE
                        """,
                        (rs, i) ->
                                new Registered(
                                        rs.getLong("issued_coupon_id"),
                                        rs.getLong("order_id"),
                                        rs.getLong("order_amount"),
                                        rs.getObject("accepted_at", LocalDateTime.class),
                                        rs.getString("state")),
                        use.userId(),
                        use.requestId());
        if (request.coupon != use.issuedCouponId()
                || request.order != use.orderId()
                || request.amount != use.orderAmount())
            return; // Conflicting submission cannot replace the canonical request read by the API.
        if (!"PROCESSING".equals(request.state)) return;

        Owned owned;
        try {
            var rows =
                    db.query(
                            """
                            SELECT * FROM issued_coupon WHERE id=? FOR UPDATE NOWAIT
                            """,
                            (rs, i) ->
                                    new Owned(
                                            rs.getLong("coupon_id"),
                                            rs.getLong("user_id"),
                                            rs.getString("status"),
                                            rs.getObject("issued_at", LocalDateTime.class),
                                            rs.getObject("expired_at", LocalDateTime.class)),
                            request.coupon);
            owned = rows.isEmpty() ? null : rows.get(0);
        } catch (DataAccessException e) {
            if (!hasSqlError(e, 3572)) throw e;
            reject(use, "COUPON_BUSY");
            return;
        }
        if (owned == null) {
            reject(use, "NOT_FOUND");
            return;
        }
        if (owned.user != use.userId()) {
            reject(use, "NOT_OWNER");
            return;
        }
        if ("USED".equals(owned.state)) {
            var previous =
                    db.queryForList(
                            """
                            SELECT discount_amount,used_at FROM coupon_usage_history
                            WHERE issued_coupon_id=? AND user_id=? AND order_id=? AND order_amount=?
                            """,
                            request.coupon,
                            use.userId(),
                            request.order,
                            request.amount);
            if (previous.isEmpty()) reject(use, "ALREADY_USED");
            else
                complete(
                        use,
                        (Number) previous.get(0).get("discount_amount"),
                        previous.get(0).get("used_at"));
            return;
        }
        if (!"ISSUED".equals(owned.state)) {
            reject(use, owned.state);
            return;
        }
        if (request.accepted.isBefore(owned.issued) || !request.accepted.isBefore(owned.expires)) {
            reject(use, "EXPIRED");
            return;
        }
        Coupon coupon = coupons.findById(owned.campaign).orElseThrow();
        if (coupon.minOrderAmount != null && request.amount < coupon.minOrderAmount) {
            reject(use, "MIN_ORDER_AMOUNT");
            return;
        }
        long discount = coupon.discount(request.amount);
        db.update(
                "UPDATE issued_coupon SET status='USED',used_at=? WHERE id=?",
                request.accepted,
                request.coupon);
        db.update(
                """
                INSERT INTO coupon_usage_history(issued_coupon_id,user_id,order_id,order_amount,discount_amount,used_at)
                VALUES(?,?,?,?,?,?)
                """,
                request.coupon,
                use.userId(),
                request.order,
                request.amount,
                discount,
                request.accepted);
        complete(use, discount, request.accepted);
    }

    private void complete(Events.Use use, Number discount, Object usedAt) {
        db.update(
                "UPDATE use_request SET state='USED',discount_amount=?,used_at=? WHERE user_id=?"
                    + " AND request_id=?",
                discount.longValue(),
                usedAt,
                use.userId(),
                use.requestId());
    }

    private void reject(Events.Use use, String reason) {
        db.update(
                "UPDATE use_request SET state='REJECTED',reason=? WHERE user_id=? AND request_id=?",
                reason,
                use.userId(),
                use.requestId());
    }

    static boolean hasSqlError(Throwable failure, int code) {
        for (Throwable e = failure; e != null; e = e.getCause()) {
            if (e instanceof SQLException sql && sql.getErrorCode() == code) return true;
        }
        return false;
    }
}
