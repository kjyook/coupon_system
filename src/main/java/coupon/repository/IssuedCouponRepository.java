package coupon.repository;

import coupon.model.CouponViews.WalletCoupon;
import coupon.model.Events;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.sql.SQLException;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;

@Repository
public class IssuedCouponRepository {
    private final JdbcTemplate db;

    public IssuedCouponRepository(JdbcTemplate db) {
        this.db = db;
    }

    public Optional<Allocation> findAllocation(long couponId, long userId) {
        return db.query(
                        """
                        SELECT id, allocation_id FROM issued_coupon WHERE coupon_id=? AND user_id=?
                        """,
                        (rs, row) -> new Allocation(rs.getLong("id"), rs.getString("allocation_id")),
                        couponId,
                        userId)
                .stream()
                .findFirst();
    }

    public record Allocation(long issuedCouponId, String allocationId) {}

    public List<WalletCoupon> findWallet(long userId, boolean usableOnly) {
        String query = """
                SELECT i.id, i.coupon_id, c.name, i.allocation_id,
                       i.issued_at, i.expired_at, i.used_at,
                       CASE WHEN i.status='ISSUED' AND i.expired_at<=UTC_TIMESTAMP(3) THEN 'EXPIRED'
                            ELSE i.status END AS status
                FROM issued_coupon i JOIN coupon c ON c.id=i.coupon_id WHERE i.user_id=?
                """;
        if (usableOnly) query += " AND i.status='ISSUED' AND i.expired_at>UTC_TIMESTAMP(3)";
        return db.query(query + " ORDER BY i.id", (rs, row) -> new WalletCoupon(
                rs.getLong("id"), rs.getLong("coupon_id"), rs.getString("name"),
                rs.getString("allocation_id"), rs.getObject("issued_at", LocalDateTime.class),
                rs.getObject("expired_at", LocalDateTime.class), rs.getObject("used_at", LocalDateTime.class),
                rs.getString("status")), userId);
    }

    public void insert(Events.Allocation allocation, LocalDateTime issuedAt, LocalDateTime expiredAt) {
        db.update("""
                INSERT INTO issued_coupon(coupon_id,user_id,allocation_id,status,issued_at,expired_at)
                VALUES(?,?,?,'ISSUED',?,?)
                """, allocation.couponId(), allocation.userId(), allocation.allocationId(), issuedAt, expiredAt);
    }

    public Optional<OwnedCoupon> lockForUse(long issuedCouponId) {
        try {
            return db.query("SELECT * FROM issued_coupon WHERE id=? FOR UPDATE NOWAIT",
                    (rs, row) -> new OwnedCoupon(
                            rs.getLong("coupon_id"), rs.getLong("user_id"), rs.getString("status"),
                            rs.getObject("issued_at", LocalDateTime.class),
                            rs.getObject("expired_at", LocalDateTime.class)), issuedCouponId)
                    .stream().findFirst();
        } catch (DataAccessException e) {
            for (Throwable cause = e; cause != null; cause = cause.getCause()) {
                if (cause instanceof SQLException sql && sql.getErrorCode() == 3572) {
                    throw new CouponLockedException(e);
                }
            }
            throw e;
        }
    }

    public void markUsed(long issuedCouponId, LocalDateTime usedAt) {
        db.update("UPDATE issued_coupon SET status='USED',used_at=? WHERE id=?", usedAt, issuedCouponId);
    }

    public record OwnedCoupon(
            long couponId, long userId, String status, LocalDateTime issuedAt, LocalDateTime expiredAt) {}

    public static class CouponLockedException extends RuntimeException {
        private CouponLockedException(DataAccessException cause) {
            super(cause);
        }
    }
}
