package coupon.repository;

import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.time.LocalDateTime;
import java.util.List;

@Repository
@Profile("worker")
public class CampaignRepository {
    private final JdbcTemplate db;

    public CampaignRepository(JdbcTemplate db) {
        this.db = db;
    }

    public void markPrepared(long couponId) {
        db.update("UPDATE coupon SET stock_prepared=true WHERE id=? AND stock_prepared=false", couponId);
    }

    public List<Long> readyToPublish() {
        return db.queryForList(
                "SELECT id FROM coupon WHERE stock_prepared=true AND stock_published=false", Long.class);
    }

    public void markPublished(long couponId) {
        db.update("UPDATE coupon SET stock_published=true WHERE id=?", couponId);
    }

    public int lockAndReadValidDays(long couponId) {
        return db.queryForObject("SELECT valid_days FROM coupon WHERE id=? FOR UPDATE", Integer.class, couponId);
    }

    public LocalDateTime currentTime() {
        return db.queryForObject("SELECT UTC_TIMESTAMP(3)", LocalDateTime.class);
    }

    public boolean incrementIssuedQuantity(long couponId) {
        return db.update("""
                UPDATE coupon SET status=IF(issued_quantity+1=total_quantity,'EXHAUSTED',status),
                    issued_quantity=issued_quantity+1 WHERE id=? AND issued_quantity<total_quantity
                """, couponId) == 1;
    }
}
