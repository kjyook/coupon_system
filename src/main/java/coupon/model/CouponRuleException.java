package coupon.model;

public class CouponRuleException extends RuntimeException {
    public enum Reason {
        DUPLICATE_ISSUE("이미 발급받은 쿠폰입니다."),
        EXHAUSTED("쿠폰 재고가 소진되었습니다."),
        OUTSIDE_ISSUE_PERIOD("쿠폰 발급 기간이 아닙니다."),
        ALLOCATION_NOT_DURABLE("배정의 디스크 기록 여부를 확인할 수 없습니다."),
        WALLET_FORBIDDEN("본인의 쿠폰만 조회할 수 있습니다.");

        private final String message;

        Reason(String message) {
            this.message = message;
        }
    }

    private final Reason reason;

    public CouponRuleException(Reason reason) {
        super(reason.message);
        this.reason = reason;
    }

    public Reason reason() {
        return reason;
    }
}
