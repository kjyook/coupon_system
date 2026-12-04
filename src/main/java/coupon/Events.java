package coupon;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;

final class Events {
    static final String ISSUE = "coupon.issue";
    static final String USE = "coupon.use";
    static final String STREAM = "coupon:allocations";
    static final String RELAY = "issue-relay";

    record Allocation(long couponId, long userId, String allocationId, long allocatedAt) {}

    record Use(long userId, long issuedCouponId, String requestId, long orderId, long orderAmount) {
        String key() {
            return userId + "/" + requestId;
        }
    }

    record Message(
            String topic, int partition, long offset, String key, String value, long acceptedMs) {}

    record Failure(Message original, String error) {}

    static LocalDateTime utc(long millis) {
        return LocalDateTime.ofInstant(Instant.ofEpochMilli(millis), ZoneOffset.UTC);
    }

    static long millis(LocalDateTime utc) {
        return utc.toInstant(ZoneOffset.UTC).toEpochMilli();
    }

    private Events() {}
}
