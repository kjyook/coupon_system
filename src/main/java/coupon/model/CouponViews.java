package coupon.model;

import java.time.LocalDateTime;

public final class CouponViews {
    private CouponViews() {}

    public record WalletCoupon(
            long issuedCouponId, long couponId, String name, String allocationId,
            LocalDateTime issuedAt, LocalDateTime expiredAt, LocalDateTime usedAt, String status) {}

    public record IssueResult(String requestId, String status, Long issuedCouponId, LocalDateTime acceptedAt) {
        public static IssueResult pending(String requestId) {
            return new IssueResult(requestId, "PROCESSING", null, null);
        }

        public boolean undecided() {
            return "PROCESSING".equals(status) || "HELD".equals(status);
        }
    }

    public record UseResult(
            String requestId, long issuedCouponId, long orderId, long orderAmount,
            String status, String reason, Long discountAmount, Long finalAmount,
            LocalDateTime acceptedAt, LocalDateTime usedAt) {}
}
