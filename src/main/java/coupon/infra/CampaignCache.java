package coupon.infra;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.exceptions.JedisException;
import redis.clients.jedis.params.SetParams;

import java.time.Duration;

@Component
public class CampaignCache {
    private static final Logger log = LoggerFactory.getLogger(CampaignCache.class);
    private final JedisPool pool;

    public CampaignCache(JedisPool pool) {
        this.pool = pool;
    }

    public enum Reason { SOLD_OUT, ENDED }

    public Reason reason(long couponId) {
        try (var redis = pool.getResource()) {
            String value = redis.get(key(couponId));
            if (Reason.SOLD_OUT.name().equals(value)) return Reason.SOLD_OUT;
            if (Reason.ENDED.name().equals(value)) return Reason.ENDED;
            return null;
        } catch (JedisException unavailable) {
            log.debug("행사 마감 캐시 조회 실패", unavailable);
            return null;
        }
    }

    public void markClosed(long couponId, Reason reason) {
        try (var redis = pool.getResource()) {
            redis.set(key(couponId), reason.name(), SetParams.setParams().nx().ex(Duration.ofDays(1).toSeconds()));
        } catch (JedisException unavailable) {
            log.debug("행사 마감 캐시 갱신 실패", unavailable);
        }
    }

    // Only for display. A terminal sell-out takes precedence over an older positive stock sample.
    public Integer displayStock(long couponId) {
        try (var redis = pool.getResource()) {
            var values = redis.mget(key(couponId), stockKey(couponId));
            if (Reason.SOLD_OUT.name().equals(values.get(0))) return 0;
            return values.get(1) == null ? null : Integer.valueOf(values.get(1));
        } catch (JedisException | NumberFormatException unavailable) {
            log.debug("재고 표시 캐시 조회 실패", unavailable);
            return null;
        }
    }

    public void cacheDisplayStock(long couponId, int remaining) {
        if (remaining == 0) {
            markClosed(couponId, Reason.SOLD_OUT);
            return;
        }
        try (var redis = pool.getResource()) {
            redis.setex(stockKey(couponId), 1, Integer.toString(remaining));
        } catch (JedisException unavailable) {
            log.debug("재고 표시 캐시 갱신 실패", unavailable);
        }
    }

    private static String stockKey(long couponId) {
        return "coupon:display-stock:" + couponId;
    }

    private static String key(long couponId) {
        return "coupon:closed:" + couponId;
    }
}
