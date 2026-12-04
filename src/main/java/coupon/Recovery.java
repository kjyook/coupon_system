package coupon;

import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.*;

@Service
@Profile("worker")
class Recovery {
    private final JdbcTemplate db;
    private final Fulfillment fulfillment;

    Recovery(JdbcTemplate db, Fulfillment fulfillment) {
        this.db = db;
        this.fulfillment = fulfillment;
    }

    static String reason(Throwable e) {
        String s = e.getClass().getSimpleName() + " " + Objects.toString(e.getMessage(), "");
        return s.substring(0, Math.min(s.length(), 650));
    }

    @Transactional
    public void register(Events.Message dlt, Events.Failure failure) {
        var job = failure.original();
        db.update(
                """
                INSERT INTO recovery_job(topic,partition_id,record_offset,event_key,payload,accepted_ms,
                    last_error,next_attempt) VALUES(?,?,?,?,?,?,?,UTC_TIMESTAMP(3)+INTERVAL 1 MINUTE)
                ON DUPLICATE KEY UPDATE id=recovery_job.id
                """,
                job.topic(),
                job.partition(),
                job.offset(),
                job.key(),
                job.value(),
                job.acceptedMs(),
                failure.error());
        fulfillment.markStored(job);
        fulfillment.markStored(dlt);
    }

    record Due(long id, int attempts) {}

    List<Due> due() {
        return db.query(
                """
                SELECT id,attempts FROM recovery_job WHERE state='WAITING' AND next_attempt<=UTC_TIMESTAMP(3)
                ORDER BY next_attempt LIMIT 32
                """,
                (rs, i) -> new Due(rs.getLong(1), rs.getInt(2)));
    }

    @Transactional
    public void replay(Due due) {
        var records =
                db.query(
                        """
                        SELECT * FROM recovery_job WHERE id=? AND attempts=? AND state='WAITING'
                        AND next_attempt<=UTC_TIMESTAMP(3) FOR UPDATE
                        """,
                        (rs, i) ->
                                new Events.Message(
                                        rs.getString("topic"),
                                        rs.getInt("partition_id"),
                                        rs.getLong("record_offset"),
                                        rs.getString("event_key"),
                                        rs.getString("payload"),
                                        rs.getLong("accepted_ms")),
                        due.id,
                        due.attempts);
        if (records.isEmpty()) return;
        var record = records.get(0);
        if (Events.USE.equals(record.topic())) fulfillment.registerUse(record);
        fulfillment.finish(record);
        db.update("UPDATE recovery_job SET state='DONE' WHERE id=?", due.id);
    }

    void delay(Due due, RuntimeException error) {
        int attempt = due.attempts + 1;
        int minutes = attempt == 1 ? 5 : 15;
        db.update(
                """
                UPDATE recovery_job SET attempts=?,state=?,last_error=?,next_attempt=TIMESTAMPADD(MINUTE,?,UTC_TIMESTAMP(3))
                WHERE id=? AND state='WAITING' AND attempts=?
                """,
                attempt,
                attempt >= 3 ? "MANUAL" : "WAITING",
                reason(error),
                minutes,
                due.id,
                due.attempts);
    }
}
