package coupon.model;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;

public final class Events {
    public static final String ISSUE_REQUEST = "coupon.issue.requests";
    public static final String ISSUE = "coupon.issue";
    public static final String USE = "coupon.use";
    public static final String ISSUE_DLT = ISSUE + ".dlt";
    public static final String USE_DLT = USE + ".dlt";

    public record Issue(long couponId, long userId, String requestId) {}

    public record Allocation(long couponId, long userId, String allocationId, long allocatedAt) {}

    public record Use(long userId, long issuedCouponId, String requestId, long orderId, long orderAmount) {
        public String key() {
            return userId + "/" + requestId;
        }
    }

    public static boolean validRequestId(String requestId) {
        return requestId != null && requestId.matches("[a-zA-Z0-9_-]{1,64}");
    }

    public record Message(
            String topic, int partition, long offset, String key, String value, long acceptedMs) {}

    public record Failure(Message original, String error) {}

    public static LocalDateTime utc(long millis) {
        return LocalDateTime.ofInstant(Instant.ofEpochMilli(millis), ZoneOffset.UTC);
    }

    private Events() {}
}
