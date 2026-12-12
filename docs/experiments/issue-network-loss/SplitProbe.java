package coupon.worker;

import coupon.model.Events;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

@Component
public final class SplitProbe {
    private static final Logger log = LoggerFactory.getLogger(SplitProbe.class);
    private final JdbcTemplate db;

    public SplitProbe(JdbcTemplate db) {
        this.db = db;
    }

    public void at(String step, Events.Issue issue) {
        if (!issue.requestId().startsWith("split-")) return;
        long connection = db.queryForObject("SELECT CONNECTION_ID()", Long.class);
        String role = System.getenv("LAB_ROLE");
        log.info("LAB_DB {} {} {} {} {}", role, issue.couponId(), issue.userId(), step, connection);
        if (!"A".equals(role) || !issue.requestId().equals("split-" + step)) return;
        String gate = "split-" + issue.couponId();
        if (db.queryForObject("SELECT GET_LOCK(?,120)", Integer.class, gate) != 1) {
            throw new IllegalStateException("experiment gate timed out");
        }
        if (db.queryForObject("SELECT RELEASE_LOCK(?)", Integer.class, gate) != 1) {
            throw new IllegalStateException("experiment DB session changed");
        }
        log.info("LAB_RELEASE {} {} {}", role, issue.couponId(), db.queryForObject("SELECT CONNECTION_ID()", Long.class));
    }
}
