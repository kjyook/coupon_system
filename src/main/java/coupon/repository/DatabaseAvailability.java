package coupon.repository;

import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;

@Component
@Profile("worker")
public class DatabaseAvailability {
    private final JdbcTemplate db;

    public DatabaseAvailability(JdbcTemplate db) {
        this.db = db;
    }

    public boolean unavailable(RuntimeException failure) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof SQLTransientConnectionException
                    || cause instanceof SQLException sql
                        && sql.getSQLState() != null && sql.getSQLState().startsWith("08")) return true;
        }
        // A database-wide outage must never consume an individual record's retry allowance.
        try {
            db.queryForObject("SELECT 1", Integer.class);
            return false;
        } catch (RuntimeException down) {
            return true;
        }
    }
}
