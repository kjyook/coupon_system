package coupon.service;

import coupon.infra.KafkaMessages;
import coupon.infra.RedisCouponStock;
import coupon.model.CouponNotFoundException;
import coupon.model.CouponRuleException;
import coupon.model.CouponStockNotReadyException;
import coupon.model.Events;
import coupon.repository.CouponRepository;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;

import static coupon.model.CouponRuleException.Reason.*;

@Service
@Profile("api")
public class CouponCommandService {
    private final RedisCouponStock stock;
    private final CouponRepository coupons;
    private final KafkaMessages messages;

    public CouponCommandService(RedisCouponStock stock, CouponRepository coupons, KafkaMessages messages) {
        this.stock = stock;
        this.coupons = coupons;
        this.messages = messages;
    }

    public String requestIssue(long couponId, long userId) {
        var reservation = stock.reserve(couponId, userId);
        return switch (reservation.status()) {
            case RESERVED -> reservation.allocationId();
            case DUPLICATE -> throw new CouponRuleException(DUPLICATE_ISSUE);
            case EXHAUSTED -> throw new CouponRuleException(EXHAUSTED);
            case OUTSIDE_PERIOD -> throw new CouponRuleException(OUTSIDE_ISSUE_PERIOD);
            case NOT_DURABLE -> throw new CouponRuleException(ALLOCATION_NOT_DURABLE);
            case MISSING -> {
                var coupon = coupons.findById(couponId).orElseThrow(CouponNotFoundException::new);
                if ("INACTIVE".equals(coupon.status) || "EXPIRED".equals(coupon.status)) {
                    throw new CouponRuleException(OUTSIDE_ISSUE_PERIOD);
                }
                throw new CouponStockNotReadyException();
            }
            case UNRECOGNIZED -> {
                if (!coupons.existsById(couponId)) throw new CouponNotFoundException();
                throw new CouponStockNotReadyException();
            }
        };
    }

    public void requestUse(Events.Use use) {
        messages.publishUse(use);
    }
}
