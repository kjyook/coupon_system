package coupon.repository;

import coupon.model.Events;
import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

@Repository
@Profile("worker")
public class ProcessedRecordRepository {
    private final JdbcTemplate db;

    public ProcessedRecordRepository(JdbcTemplate db) {
        this.db = db;
    }

    public void markStored(Events.Message message) {
        markAllStored(List.of(message));
    }

    public void markAllStored(List<Events.Message> sources) {
        var args = new ArrayList<Object>();
        for (var source : sources) {
            Collections.addAll(args, source.topic(), source.partition(), source.offset());
        }
        db.update("INSERT INTO processed_record(topic,partition_id,record_offset) VALUES "
                + String.join(",", Collections.nCopies(sources.size(), "(?,?,?)"))
                + " ON DUPLICATE KEY UPDATE record_offset=processed_record.record_offset", args.toArray());
    }

    public long confirmedBefore(String topic, int partition) {
        return db.queryForObject("""
                SELECT COALESCE(MAX(confirmed_before),0) FROM kafka_cleanup_progress
                WHERE topic=? AND partition_id=?
                """, Long.class, topic, partition);
    }

    public List<Long> storedOffsets(String topic, int partition, long from, long committed) {
        return db.queryForList("""
                SELECT record_offset FROM processed_record WHERE topic=? AND partition_id=?
                AND record_offset>=? AND record_offset<? ORDER BY record_offset LIMIT 2000
                """, Long.class, topic, partition, from, committed);
    }

    public void advanceConfirmedBefore(String topic, int partition, long end) {
        db.update("""
                INSERT INTO kafka_cleanup_progress(topic,partition_id,confirmed_before)
                VALUES(?,?,?) ON DUPLICATE KEY UPDATE confirmed_before=GREATEST(confirmed_before,?)
                """, topic, partition, end, end);
    }

    public void forgetBefore(String topic, int partition, long end) {
        db.update("DELETE FROM processed_record WHERE topic=? AND partition_id=? AND record_offset<?",
                topic, partition, end);
    }
}
