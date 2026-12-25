package coupon;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

import java.security.Security;

@EnableScheduling
@SpringBootApplication
public class CouponApplication {
    public static void main(String[] args) {
        // A stopped container loses its DNS name. The JVM would remember that failure for 10 seconds after recovery.
        Security.setProperty("networkaddress.cache.negative.ttl", "1");
        SpringApplication.run(CouponApplication.class, args);
    }
}
