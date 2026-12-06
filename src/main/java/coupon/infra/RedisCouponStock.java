package coupon.infra;

import coupon.model.Coupon;
import coupon.model.CouponStockNotReadyException;
import coupon.model.Events;
import org.springframework.core.io.ClassPathResource;
import org.springframework.stereotype.Component;
import redis.clients.jedis.JedisPool;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;

@Component
public class RedisCouponStock {
    private final JedisPool pool;
    private final String reserveScript;

    public RedisCouponStock(JedisPool pool) throws IOException {
        this.pool = pool;
        try (var stream = new ClassPathResource("redis/reserve.lua").getInputStream()) {
            reserveScript = new String(stream.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    public Reservation reserve(long couponId, long userId) {
        String allocationId = UUID.randomUUID().toString();
        String result;
        try (var redis = pool.getResource()) {
            result = (String) redis.eval(reserveScript,
                    List.of(key(couponId), winners(couponId), RedisAllocationStream.STREAM),
                    List.of(Long.toString(userId), Long.toString(couponId), allocationId));
            if ("OK".equals(result) && redis.waitAOF(1, 0, 2000).getKey() != 1L) {
                return new Reservation(ReservationStatus.NOT_DURABLE, null);
            }
        }
        var status = switch (result) {
            case "OK" -> ReservationStatus.RESERVED;
            case "DUPLICATE" -> ReservationStatus.DUPLICATE;
            case "EXHAUSTED" -> ReservationStatus.EXHAUSTED;
            case "PERIOD" -> ReservationStatus.OUTSIDE_PERIOD;
            case "MISSING" -> ReservationStatus.MISSING;
            default -> ReservationStatus.UNRECOGNIZED;
        };
        return new Reservation(status, "OK".equals(result) ? allocationId : null);
    }

    public int remaining(long couponId) {
        try (var redis = pool.getResource()) {
            var fields = redis.hmget(key(couponId), "open", "remaining");
            requireOpen(fields.get(0));
            return Integer.parseInt(fields.get(1));
        }
    }

    public String allocation(long couponId, long userId) {
        try (var redis = pool.getResource()) {
            requireOpen(redis.hget(key(couponId), "open"));
            return redis.hget(winners(couponId), Long.toString(userId));
        }
    }

    public void prepare(Coupon coupon) {
        try (var redis = pool.getResource()) {
            redis.eval("""
                    if redis.call('EXISTS', KEYS[1]) == 0 then
                      redis.call('HSET', KEYS[1], 'start', ARGV[1], 'finish', ARGV[2],
                                 'remaining', ARGV[3], 'open', '0')
                    end
                    return 1
                    """, List.of(key(coupon.id)), List.of(
                    Long.toString(Events.millis(coupon.startDate)),
                    Long.toString(Events.millis(coupon.endDate)), Integer.toString(coupon.totalQuantity)));
        }
    }

    public boolean publish(long couponId) {
        try (var redis = pool.getResource()) {
            return Long.valueOf(1).equals(redis.eval("""
                    if redis.call('HEXISTS', KEYS[1], 'remaining') == 0 then return 0 end
                    redis.call('HSET', KEYS[1], 'open', '1')
                    return 1
                    """, List.of(key(couponId)), List.of()));
        }
    }

    private static void requireOpen(String open) {
        if (!"1".equals(open)) throw new CouponStockNotReadyException();
    }

    private static String key(long couponId) {
        return "coupon:" + couponId;
    }

    private static String winners(long couponId) {
        return key(couponId) + ":winners";
    }

    public enum ReservationStatus { RESERVED, DUPLICATE, EXHAUSTED, OUTSIDE_PERIOD, MISSING, NOT_DURABLE, UNRECOGNIZED }

    public record Reservation(ReservationStatus status, String allocationId) {}
}
