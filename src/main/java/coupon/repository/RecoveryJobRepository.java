package coupon.repository;

import coupon.model.Events;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;

@Repository
public class RecoveryJobRepository {
    private static final String DUE = "(state='READY' OR state='WAITING' AND next_attempt<=UTC_TIMESTAMP(3))";
    private final JdbcTemplate db;

    public RecoveryJobRepository(JdbcTemplate db) {
        this.db = db;
    }

    public void register(Events.Failure failure) {
        register(failure, "WAITING", false);
    }

    public void registerHeldIssue(Events.Failure failure) {
        register(failure, "WAITING", true);
    }

    /** Kept for inspection only. Its applicant cannot be trusted, so there is no seat and no automatic retry. */
    public void registerUnreadable(Events.Failure failure) {
        register(failure, "MANUAL", false);
    }

    private void register(Events.Failure failure, String state, boolean holdsSeat) {
        var job = failure.original();
        String key = job.key() == null ? null : job.key().substring(0, Math.min(job.key().length(), 160));
        db.update("""
                INSERT INTO recovery_job(topic,partition_id,record_offset,event_key,payload,accepted_ms,
                    last_error,state,holds_seat,next_attempt)
                VALUES(?,?,?,?,?,?,?,?,?,UTC_TIMESTAMP(3)+INTERVAL 1 MINUTE)
                ON DUPLICATE KEY UPDATE id=recovery_job.id
                """, job.topic(), job.partition(), job.offset(), key, job.value(),
                job.acceptedMs(), failure.error(), state, holdsSeat);
    }

    public List<DueJob> findDue() {
        return db.query("SELECT id,attempts,state FROM recovery_job WHERE " + DUE
                        + " ORDER BY next_attempt LIMIT 32",
                (rs, row) -> new DueJob(rs.getLong(1), rs.getInt(2), "READY".equals(rs.getString(3))));
    }

    public Optional<Events.Message> lockDue(DueJob due) {
        return db.query("SELECT * FROM recovery_job WHERE id=? AND attempts=? AND " + DUE + " FOR UPDATE",
                (rs, row) -> new Events.Message(
                        rs.getString("topic"), rs.getInt("partition_id"), rs.getLong("record_offset"),
                        rs.getString("event_key"), rs.getString("payload"), rs.getLong("accepted_ms")),
                due.id(), due.attempts()).stream().findFirst();
    }

    public void markDone(long id) {
        db.update("UPDATE recovery_job SET state='DONE' WHERE id=?", id);
    }

    public void reschedule(DueJob due, int attempts, String state, String error, int minutes) {
        db.update("""
                UPDATE recovery_job SET attempts=?,state=?,last_error=?,next_attempt=TIMESTAMPADD(MINUTE,?,UTC_TIMESTAMP(3))
                WHERE id=? AND state=? AND attempts=?
                """, attempts, state, error, minutes, due.id(), due.requested() ? "READY" : "WAITING", due.attempts());
    }

    public record DueJob(long id, int attempts, boolean requested) {}

    public List<OpenJob> findOpen(long afterId, int limit) {
        return db.query("""
                SELECT * FROM recovery_job WHERE state IN ('WAITING','READY','MANUAL') AND id>? ORDER BY id LIMIT ?
                """, (rs, row) -> new OpenJob(rs.getLong("id"), rs.getString("topic"), rs.getInt("partition_id"),
                rs.getLong("record_offset"), rs.getString("payload"), rs.getString("last_error"), rs.getString("state"),
                rs.getBoolean("holds_seat"), rs.getInt("attempts"), rs.getObject("next_attempt", LocalDateTime.class)),
                afterId, limit);
    }

    public record OpenJob(long id, String topic, int partition, long offset, String payload, String lastError,
                          String state, boolean holdsSeat, int attempts, LocalDateTime nextAttempt) {}

    public boolean exists(long id) {
        return Boolean.TRUE.equals(db.queryForObject(
                "SELECT EXISTS(SELECT 1 FROM recovery_job WHERE id=?)", Boolean.class, id));
    }

    // The row lock lets one of several simultaneous clicks through. The rest see READY and change nothing.
    public boolean requestRetry(long id) {
        return db.update("""
                UPDATE recovery_job SET state='READY' WHERE id=? AND state IN ('WAITING','MANUAL')
                AND (holds_seat OR topic<>?)
                """, id, Events.ISSUE_REQUEST) == 1;
    }

    public Optional<Rejected> reject(long id) {
        if (db.update("""
                UPDATE recovery_job SET state='REJECTED' WHERE id=? AND state IN ('WAITING','MANUAL') AND topic=?
                """, id, Events.ISSUE_REQUEST) == 0) return Optional.empty();
        return db.query("SELECT payload,holds_seat FROM recovery_job WHERE id=?",
                (rs, row) -> new Rejected(rs.getString(1), rs.getBoolean(2)), id).stream().findFirst();
    }

    public record Rejected(String payload, boolean holdsSeat) {}

    public void audit(long id, String operator, String action, String reason) {
        db.update("""
                INSERT INTO admin_audit_log(recovery_job_id,operator_id,action,reason,created_at)
                VALUES(?,?,?,?,UTC_TIMESTAMP(3))
                """, id, operator, action, reason);
    }
}
