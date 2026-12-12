package coupon.service;

import coupon.infra.CampaignCache;
import coupon.model.Coupon;
import coupon.model.CouponNotFoundException;
import coupon.model.CouponRuleException;
import coupon.model.CouponViews.IssueResult;
import coupon.model.CouponViews.UseResult;
import coupon.model.CouponViews.WalletCoupon;
import coupon.model.Events;
import coupon.repository.CouponRepository;
import coupon.repository.IssueRequestRepository;
import coupon.repository.IssuedCouponRepository;
import coupon.repository.UseRequestRepository;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;

@Service
@Profile("api")
public class CouponQueryService {
    private final CouponRepository coupons;
    private final IssuedCouponRepository issuedCoupons;
    private final UseRequestRepository useRequests;
    private final CampaignCache closures;
    private final IssueRequestRepository issueRequests;

    public CouponQueryService(
            CouponRepository coupons, IssuedCouponRepository issuedCoupons,
            UseRequestRepository useRequests, CampaignCache closures, IssueRequestRepository issueRequests) {
        this.coupons = coupons;
        this.issuedCoupons = issuedCoupons;
        this.useRequests = useRequests;
        this.closures = closures;
        this.issueRequests = issueRequests;
    }

    public List<AvailableCoupon> available() {
        return coupons.findAvailableAt(LocalDateTime.now(ZoneOffset.UTC)).stream()
                .map(c -> new AvailableCoupon(c, c.totalQuantity - c.issuedQuantity)).toList();
    }

    public int remaining(long couponId) {
        Integer cached = closures.displayStock(couponId);
        if (cached != null) return cached;
        var coupon = coupons.findById(couponId).orElseThrow(CouponNotFoundException::new);
        int remaining = coupon.totalQuantity - coupon.issuedQuantity;
        closures.cacheDisplayStock(couponId, remaining);
        return remaining;
    }

    public Optional<IssueResult> receipt(Events.Issue request) {
        return issueRequests.find(request);
    }

    public IssueStatus issueStatus(long couponId, long userId) {
        var issued = issuedCoupons.findAllocation(couponId, userId);
        if (issued.isPresent()) {
            var allocation = issued.get();
            return new IssueStatus(
                    "ISSUED", allocation.issuedCouponId(), allocation.allocationId());
        }

        requireExistingCoupon(couponId);
        var state = issueRequests.latestState(couponId, userId).orElse("UNCONFIRMED");
        return new IssueStatus(state, null, null);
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

    public record IssueStatus(String status, Long issuedCouponId, String allocationId) {}

    public record AvailableCoupon(Coupon coupon, int remaining) {}
}
