package coupon;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.io.ClassPathResource;
import org.springframework.stereotype.Component;

import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.*;

@Configuration
class RedisConfiguration {
    @Bean(destroyMethod = "close")
    JedisPool jedisPool(
            @Value("${REDIS_HOST:localhost}") String host, @Value("${REDIS_PORT:6379}") int port) {
        var config = new JedisPoolConfig();
        config.setMaxTotal(48);
        config.setTestOnBorrow(true);
        return new JedisPool(config, host, port, 3000);
    }
}

@Component
class Stock {
    private final JedisPool pool;
    private final CouponRepository coupons;
    private final String reserve;

    Stock(JedisPool pool, CouponRepository coupons) throws IOException {
        this.pool = pool;
        this.coupons = coupons;
        try (var stream = new ClassPathResource("redis/reserve.lua").getInputStream()) {
            reserve = new String(stream.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    static String key(long id) {
        return "coupon:" + id;
    }

    static String winners(long id) {
        return key(id) + ":winners";
    }

    private ApiException missing(long id) {
        if (!coupons.existsById(id)) return new CouponNotFoundException();
        return new ApiException(503, "쿠폰 재고를 확인할 수 없습니다.");
    }

    String allocate(long id, long user) {
        String allocation = UUID.randomUUID().toString();
        String result;
        try (var redis = pool.getResource()) {
            result =
                    (String)
                            redis.eval(
                                    reserve,
                                    List.of(key(id), winners(id), Events.STREAM),
                                    List.of(Long.toString(user), Long.toString(id), allocation));
            if ("OK".equals(result) && redis.waitAOF(1, 0, 2000).getKey() != 1L)
                throw new ApiException(503, "배정의 디스크 기록 여부를 확인할 수 없습니다.");
        }
        return switch (result) {
            case "OK" -> allocation;
            case "DUPLICATE" -> throw new DuplicateCouponIssueException();
            case "EXHAUSTED" -> throw new CouponExhaustedException();
            case "PERIOD" -> throw new CouponNotAvailableException();
            case "MISSING" -> {
                Coupon coupon = coupons.findById(id).orElseThrow(CouponNotFoundException::new);
                if ("INACTIVE".equals(coupon.status) || "EXPIRED".equals(coupon.status))
                    throw new CouponNotAvailableException();
                throw new ApiException(503, "쿠폰 재고를 확인할 수 없습니다.");
            }
            default -> throw missing(id);
        };
    }

    int remaining(long id) {
        try (var redis = pool.getResource()) {
            List<String> fields = redis.hmget(key(id), "open", "remaining");
            if (!"1".equals(fields.get(0))) throw missing(id);
            return Integer.parseInt(fields.get(1));
        }
    }

    String allocation(long id, long user) {
        try (var redis = pool.getResource()) {
            if (!"1".equals(redis.hget(key(id), "open"))) throw missing(id);
            return redis.hget(winners(id), Long.toString(user));
        }
    }

    void prepare(Coupon coupon) {
        try (var redis = pool.getResource()) {
            redis.eval(
                    """
                    if redis.call('EXISTS', KEYS[1]) == 0 then
                      redis.call('HSET', KEYS[1], 'start', ARGV[1], 'finish', ARGV[2],
                                 'remaining', ARGV[3], 'open', '0')
                    end
                    return 1
                    """,
                    List.of(key(coupon.id)),
                    List.of(
                            Long.toString(Events.millis(coupon.startDate)),
                            Long.toString(Events.millis(coupon.endDate)),
                            Integer.toString(coupon.totalQuantity)));
        }
    }

    boolean publish(long id) {
        try (var redis = pool.getResource()) {
            return Long.valueOf(1)
                    .equals(
                            redis.eval(
                                    """
                                    if redis.call('HEXISTS', KEYS[1], 'remaining') == 0 then return 0 end
                                    redis.call('HSET', KEYS[1], 'open', '1')
                                    return 1
                                    """,
                                    List.of(key(id)),
                                    List.of()));
        }
    }
}
