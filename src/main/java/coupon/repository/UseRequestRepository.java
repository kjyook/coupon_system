package coupon.repository;

import coupon.model.CouponViews.UseResult;
import coupon.model.Events;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.time.LocalDateTime;
import java.util.Optional;

@Repository
public class UseRequestRepository {
    private final JdbcTemplate db;

    public UseRequestRepository(JdbcTemplate db) {
        this.db = db;
    }

    public Optional<UseResult> findResult(long userId, String requestId) {
        return db.query("""
                SELECT request_id, issued_coupon_id, order_id, order_amount, state, reason,
                       discount_amount, order_amount-discount_amount AS final_amount, accepted_at, used_at
                FROM use_request WHERE user_id=? AND request_id=?
                """, (rs, row) -> new UseResult(
                rs.getString("request_id"), rs.getLong("issued_coupon_id"), rs.getLong("order_id"),
                rs.getLong("order_amount"), rs.getString("state"), rs.getString("reason"),
                rs.getObject("discount_amount", Long.class), rs.getObject("final_amount", Long.class),
                rs.getObject("accepted_at", LocalDateTime.class), rs.getObject("used_at", LocalDateTime.class)),
                userId, requestId)
                .stream().findFirst();
    }

    public void register(Events.Use use, Events.Message source) {
        db.update("""
                INSERT INTO use_request(user_id, request_id, issued_coupon_id, order_id, order_amount,
                                        accepted_at, source_partition, source_offset)
                VALUES(?,?,?,?,?,?,?,?) ON DUPLICATE KEY UPDATE request_id=use_request.request_id
                """, use.userId(), use.requestId(), use.issuedCouponId(), use.orderId(), use.orderAmount(),
                Events.utc(source.acceptedMs()), source.partition(), source.offset());
    }

    public RegisteredUse lock(Events.Use use) {
        return db.queryForObject("SELECT * FROM use_request WHERE user_id=? AND request_id=? FOR UPDATE",
                (rs, row) -> new RegisteredUse(
                        rs.getLong("issued_coupon_id"), rs.getLong("order_id"), rs.getLong("order_amount"),
                        rs.getObject("accepted_at", LocalDateTime.class), rs.getString("state")),
                use.userId(), use.requestId());
    }

    public void complete(Events.Use use, long discount, LocalDateTime usedAt) {
        db.update("""
                UPDATE use_request SET state='USED',discount_amount=?,used_at=? WHERE user_id=? AND request_id=?
                """, discount, usedAt, use.userId(), use.requestId());
    }

    public void reject(Events.Use use, String reason) {
        db.update("UPDATE use_request SET state='REJECTED',reason=? WHERE user_id=? AND request_id=?",
                reason, use.userId(), use.requestId());
    }

    public record RegisteredUse(
            long issuedCouponId, long orderId, long orderAmount, LocalDateTime acceptedAt, String state) {
        public boolean matches(Events.Use use) {
            return issuedCouponId == use.issuedCouponId() && orderId == use.orderId()
                    && orderAmount == use.orderAmount();
        }
    }
}
