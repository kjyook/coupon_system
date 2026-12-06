package coupon.controller;

public class ApiException extends RuntimeException {
    private final int status;

    public ApiException(int status, String message) {
        super(message);
        this.status = status;
    }

    public int status() {
        return status;
    }

    public static void requirePositive(long value) {
        if (value <= 0) throw new ApiException(400, "양의 정수가 필요합니다.");
    }
}
