package coupon.repository;

import coupon.model.Events;
import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.time.LocalDateTime;
import java.util.Optional;

@Repository
@Profile("worker")
public class CouponUsageRepository {
    private final JdbcTemplate db;

    public CouponUsageRepository(JdbcTemplate db) {
        this.db = db;
    }

    public Optional<Usage> findMatchingUse(Events.Use use) {
        return db.query("""
                SELECT discount_amount,used_at FROM coupon_usage_history
                WHERE issued_coupon_id=? AND user_id=? AND order_id=? AND order_amount=?
                """, (rs, row) -> new Usage(rs.getLong("discount_amount"),
                rs.getObject("used_at", LocalDateTime.class)),
                use.issuedCouponId(), use.userId(), use.orderId(), use.orderAmount()).stream().findFirst();
    }

    public void recordUse(Events.Use use, long discount, LocalDateTime usedAt) {
        db.update("""
                INSERT INTO coupon_usage_history(issued_coupon_id,user_id,order_id,order_amount,discount_amount,used_at)
                VALUES(?,?,?,?,?,?)
                """, use.issuedCouponId(), use.userId(), use.orderId(), use.orderAmount(), discount, usedAt);
    }

    public record Usage(long discount, LocalDateTime usedAt) {}
}
