package coupon.model;

public class CouponRuleException extends RuntimeException {
    public enum Reason {
        EVENT_CLOSED("마감된 행사입니다."),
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
