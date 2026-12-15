package coupon.repository;

import coupon.model.CouponViews.WalletCoupon;
import coupon.model.Events;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.support.GeneratedKeyHolder;
import org.springframework.stereotype.Repository;

import java.sql.SQLException;
import java.sql.Statement;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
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

    public Map<Long, Long> findOwners(long couponId, Set<Long> users) {
        var owners = new HashMap<Long, Long>();
        if (users.isEmpty()) return owners;
        var args = new ArrayList<Object>();
        args.add(couponId);
        args.addAll(users);
        db.query("SELECT user_id,id FROM issued_coupon WHERE coupon_id=? AND user_id IN ("
                        + String.join(",", Collections.nCopies(users.size(), "?")) + ")",
                rs -> { owners.put(rs.getLong(1), rs.getLong(2)); }, args.toArray());
        return owners;
    }

    public void insertWinners(long couponId, Set<Long> winners, int days) {
        var args = new ArrayList<Object>();
        for (long user : winners) {
            Collections.addAll(args, couponId, user, UUID.randomUUID().toString(), days);
        }
        String values = "(?,?,?,'ISSUED',UTC_TIMESTAMP(3),TIMESTAMPADD(DAY,?,UTC_TIMESTAMP(3)))";
        db.update("INSERT INTO issued_coupon(coupon_id,user_id,allocation_id,status,issued_at,expired_at) VALUES "
                + String.join(",", Collections.nCopies(winners.size(), values)), args.toArray());
    }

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

    public long insert(Events.Allocation allocation, int validDays) {
        var generated = new GeneratedKeyHolder();
        db.update(connection -> {
            var statement = connection.prepareStatement("""
                    INSERT INTO issued_coupon(coupon_id,user_id,allocation_id,status,issued_at,expired_at)
                    VALUES(?,?,?,'ISSUED',UTC_TIMESTAMP(3),TIMESTAMPADD(DAY,?,UTC_TIMESTAMP(3)))
                    """, Statement.RETURN_GENERATED_KEYS);
            statement.setLong(1, allocation.couponId());
            statement.setLong(2, allocation.userId());
            statement.setString(3, allocation.allocationId());
            statement.setInt(4, validDays);
            return statement;
        }, generated);
        return java.util.Objects.requireNonNull(generated.getKey()).longValue();
    }

    public record IssueInsert(long issuedCouponId, boolean alreadyIssued) {}

    public IssueInsert insertOrFindDuplicate(Events.Allocation allocation, int validDays) {
        try {
            return new IssueInsert(insert(allocation, validDays), false);
        } catch (DuplicateKeyException conflict) {
            // A collision on the generated allocation ID must not be reported as a user duplicate.
            var original = db.queryForList("""
                    SELECT owned.id FROM issued_coupon owned
                    LEFT JOIN issued_coupon collision ON collision.allocation_id=?
                    WHERE owned.coupon_id=? AND owned.user_id=? AND collision.id IS NULL
                    FOR SHARE
                    """, Long.class, allocation.allocationId(), allocation.couponId(), allocation.userId());
            if (original.isEmpty()) throw conflict;
            return new IssueInsert(original.get(0), true);
        }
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
