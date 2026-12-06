package coupon.service;

import coupon.infra.RedisCouponStock;
import coupon.model.Coupon;
import coupon.repository.CampaignRepository;
import coupon.repository.CouponRepository;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;

@Service
@Profile("worker")
public class CouponCampaignService {
    private final RedisCouponStock stock;
    private final CouponRepository coupons;
    private final CampaignRepository campaigns;

    public CouponCampaignService(RedisCouponStock stock, CouponRepository coupons, CampaignRepository campaigns) {
        this.stock = stock;
        this.coupons = coupons;
        this.campaigns = campaigns;
    }

    public void prepareNewEvents() {
        for (Coupon coupon : coupons.findByStockPreparedFalseOrderById()) {
            if (!"ACTIVE".equals(coupon.status)) continue;
            stock.prepare(coupon);
            campaigns.markPrepared(coupon.id);
        }
        for (long id : campaigns.readyToPublish()) {
            if (stock.publish(id)) campaigns.markPublished(id);
        }
    }
}
