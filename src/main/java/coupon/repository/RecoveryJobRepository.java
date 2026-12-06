package coupon.repository;

import coupon.model.Events;
import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.Optional;

@Repository
@Profile("worker")
public class RecoveryJobRepository {
    private final JdbcTemplate db;

    public RecoveryJobRepository(JdbcTemplate db) {
        this.db = db;
    }

    public void register(Events.Failure failure) {
        var job = failure.original();
        db.update("""
                INSERT INTO recovery_job(topic,partition_id,record_offset,event_key,payload,accepted_ms,
                    last_error,next_attempt) VALUES(?,?,?,?,?,?,?,UTC_TIMESTAMP(3)+INTERVAL 1 MINUTE)
                ON DUPLICATE KEY UPDATE id=recovery_job.id
                """, job.topic(), job.partition(), job.offset(), job.key(), job.value(),
                job.acceptedMs(), failure.error());
    }

    public List<DueJob> findDue() {
        return db.query("""
                SELECT id,attempts FROM recovery_job WHERE state='WAITING' AND next_attempt<=UTC_TIMESTAMP(3)
                ORDER BY next_attempt LIMIT 32
                """, (rs, row) -> new DueJob(rs.getLong(1), rs.getInt(2)));
    }

    public Optional<Events.Message> lockDue(DueJob due) {
        return db.query("""
                SELECT * FROM recovery_job WHERE id=? AND attempts=? AND state='WAITING'
                AND next_attempt<=UTC_TIMESTAMP(3) FOR UPDATE
                """, (rs, row) -> new Events.Message(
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
                WHERE id=? AND state='WAITING' AND attempts=?
                """, attempts, state, error, minutes, due.id(), due.attempts());
    }

    public record DueJob(long id, int attempts) {}
}
