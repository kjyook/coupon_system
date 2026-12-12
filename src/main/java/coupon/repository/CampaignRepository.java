package coupon.repository;

import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
@Profile("worker")
public class CampaignRepository {
    private final JdbcTemplate db;

    public CampaignRepository(JdbcTemplate db) {
        this.db = db;
    }

    public int lockAndReadValidDays(long couponId) {
        return db.queryForObject("SELECT valid_days FROM coupon WHERE id=? FOR UPDATE", Integer.class, couponId);
    }

    public boolean incrementIssuedQuantity(long couponId) {
        return db.update("""
                UPDATE coupon SET status=IF(issued_quantity+1=total_quantity,'EXHAUSTED',status),
                    issued_quantity=issued_quantity+1 WHERE id=? AND issued_quantity<total_quantity
                """, couponId) == 1;
    }
}
