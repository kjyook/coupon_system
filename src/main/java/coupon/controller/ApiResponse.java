package coupon.controller;

public record ApiResponse(boolean success, Object data, String message) {
    public static ApiResponse ok(Object data) {
        return new ApiResponse(true, data, null);
    }

    public static ApiResponse error(String message) {
        return new ApiResponse(false, null, message);
    }
}
