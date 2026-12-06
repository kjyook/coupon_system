package coupon.service;

import coupon.infra.RedisCouponStock;
import coupon.model.Coupon;
import coupon.model.CouponNotFoundException;
import coupon.model.CouponRuleException;
import coupon.model.CouponStockNotReadyException;
import coupon.model.CouponViews.UseResult;
import coupon.model.CouponViews.WalletCoupon;
import coupon.repository.CouponRepository;
import coupon.repository.IssuedCouponRepository;
import coupon.repository.UseRequestRepository;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

@Service
@Profile("api")
public class CouponQueryService {
    private final CouponRepository coupons;
    private final IssuedCouponRepository issuedCoupons;
    private final UseRequestRepository useRequests;
    private final RedisCouponStock stock;

    public CouponQueryService(
            CouponRepository coupons, IssuedCouponRepository issuedCoupons,
            UseRequestRepository useRequests, RedisCouponStock stock) {
        this.coupons = coupons;
        this.issuedCoupons = issuedCoupons;
        this.useRequests = useRequests;
        this.stock = stock;
    }

    public List<AvailableCoupon> available() {
        var entries = new ArrayList<AvailableCoupon>();
        for (Coupon coupon : coupons.findAvailableAt(LocalDateTime.now(ZoneOffset.UTC))) {
            int remaining = remaining(coupon.id);
            if (remaining > 0) entries.add(new AvailableCoupon(coupon, remaining));
        }
        return entries;
    }

    public int remaining(long couponId) {
        try {
            return stock.remaining(couponId);
        } catch (CouponStockNotReadyException notReady) {
            requireExistingCoupon(couponId);
            throw notReady;
        }
    }

    public IssueStatus issueStatus(long couponId, long userId) {
        var issued = issuedCoupons.findAllocation(couponId, userId);
        if (issued.isPresent()) {
            var allocation = issued.get();
            return new IssueStatus(
                    IssueState.ISSUED, allocation.issuedCouponId(), allocation.allocationId());
        }

        try {
            String allocationId = stock.allocation(couponId, userId);
            if (allocationId == null) return new IssueStatus(IssueState.NOT_APPLIED, null, null);
            return new IssueStatus(IssueState.PROCESSING, null, allocationId);
        } catch (CouponStockNotReadyException notReady) {
            requireExistingCoupon(couponId);
            throw notReady;
        }
    }

    public List<WalletCoupon> wallet(long ownerId, long userId, boolean usableOnly) {
        if (ownerId != userId) throw new CouponRuleException(CouponRuleException.Reason.WALLET_FORBIDDEN);
        return issuedCoupons.findWallet(ownerId, usableOnly);
    }

    public Optional<UseResult> useStatus(long userId, String requestId) {
        return useRequests.findResult(userId, requestId);
    }

    private void requireExistingCoupon(long couponId) {
        if (!coupons.existsById(couponId)) throw new CouponNotFoundException();
    }

    public enum IssueState { NOT_APPLIED, PROCESSING, ISSUED }

    public record IssueStatus(IssueState status, Long issuedCouponId, String allocationId) {}

    public record AvailableCoupon(Coupon coupon, int remaining) {}
}
