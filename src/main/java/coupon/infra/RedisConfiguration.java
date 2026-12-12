package coupon.infra;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;

@Configuration
class RedisConfiguration {
    @Bean(destroyMethod = "close")
    JedisPool jedisPool(
            @Value("${REDIS_HOST:localhost}") String host, @Value("${REDIS_PORT:6379}") int port) {
        var config = new JedisPoolConfig();
        config.setMaxTotal(48);
        config.setMaxWait(java.time.Duration.ofMillis(250));
        config.setTestOnBorrow(true);
        return new JedisPool(config, host, port, 3000);
    }
}
