package coupon.model;

public class CouponStockNotReadyException extends RuntimeException {
    public CouponStockNotReadyException() {
        super("쿠폰 재고를 확인할 수 없습니다.");
    }
}
