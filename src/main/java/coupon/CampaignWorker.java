package coupon;

import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@Profile("worker")
class CampaignWorker {
    private final Stock stock;
    private final CouponRepository coupons;
    private final JdbcTemplate db;

    CampaignWorker(Stock stock, CouponRepository coupons, JdbcTemplate db) {
        this.stock = stock;
        this.coupons = coupons;
        this.db = db;
    }

    @Scheduled(fixedDelay = 2000)
    void prepareNewEvents() {
        for (Coupon coupon : coupons.findByStockPreparedFalseOrderById()) {
            if (!"ACTIVE".equals(coupon.status)) continue;
            stock.prepare(coupon);
            db.update(
                    "UPDATE coupon SET stock_prepared=true WHERE id=? AND stock_prepared=false",
                    coupon.id);
        }
        for (long id :
                db.queryForList(
                        "SELECT id FROM coupon WHERE stock_prepared=true AND stock_published=false",
                        Long.class)) {
            if (stock.publish(id))
                db.update("UPDATE coupon SET stock_published=true WHERE id=?", id);
        }
    }
}
