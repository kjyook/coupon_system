package coupon.repository;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

/** Every change keeps issued + held + forfeited within the total and runs under the campaign row lock. */
@Repository
public class CampaignRepository {
    private static final String TAKEN = "issued_quantity+held_quantity+forfeited_quantity";
    private final JdbcTemplate db;

    public CampaignRepository(JdbcTemplate db) {
        this.db = db;
    }

    public int lockAndReadValidDays(long couponId) {
        return db.queryForObject("SELECT valid_days FROM coupon WHERE id=? FOR UPDATE", Integer.class, couponId);
    }

    public boolean incrementIssuedQuantity(long couponId, int count) {
        return take("issued_quantity", couponId, count);
    }

    public boolean holdSeat(long couponId) {
        return take("held_quantity", couponId, 1);
    }

    private boolean take(String column, long couponId, int count) {
        if (count < 1) throw new IllegalArgumentException("empty issuance");
        // MySQL applies assignments from left to right, so the status sees the quantities before this change.
        return db.update("UPDATE coupon SET status=IF(" + TAKEN + "+?=total_quantity,'EXHAUSTED',status),"
                + column + "=" + column + "+? WHERE id=? AND " + TAKEN + "+?<=total_quantity",
                count, count, couponId, count) == 1;
    }

    public boolean issueHeldSeat(long couponId) {
        return db.update("""
                UPDATE coupon SET held_quantity=held_quantity-1, issued_quantity=issued_quantity+1
                WHERE id=? AND held_quantity>0
                """, couponId) == 1;
    }

    /**
     * A full campaign has already turned later applicants away. Reopening the seat would let someone
     * who applies tomorrow pass them, so it ends unissued instead.
     */
    public boolean releaseHeldSeat(long couponId) {
        return db.update("UPDATE coupon SET forfeited_quantity=forfeited_quantity+IF(" + TAKEN
                + "=total_quantity,1,0), held_quantity=held_quantity-1 WHERE id=? AND held_quantity>0", couponId) == 1;
    }
}
