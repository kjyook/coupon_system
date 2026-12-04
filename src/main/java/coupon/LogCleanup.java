package coupon;

import jakarta.annotation.PreDestroy;

import org.apache.kafka.clients.admin.*;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;

@Component
@Profile("worker")
class LogCleanup {
    private final Admin admin;
    private final JdbcTemplate db;
    private static final Map<String, String> OWNERS =
            Map.of(
                    Events.ISSUE,
                    KafkaWorker.ISSUE_GROUP,
                    Events.USE,
                    KafkaWorker.USE_GROUP,
                    "coupon.issue.dlt",
                    KafkaWorker.DLT_GROUP,
                    "coupon.use.dlt",
                    KafkaWorker.DLT_GROUP);

    LogCleanup(JdbcTemplate db, @Value("${spring.kafka.bootstrap-servers}") String brokers) {
        this.db = db;
        this.admin =
                Admin.create(
                        Map.of(
                                AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG,
                                brokers,
                                AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG,
                                3000,
                                AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG,
                                5000));
    }

    @PreDestroy
    void close() {
        admin.close(Duration.ofSeconds(1));
    }

    @Scheduled(initialDelay = 15000, fixedDelay = 10000)
    void trim() throws Exception {
        for (String group : new TreeSet<>(OWNERS.values())) {
            var positions =
                    admin.listConsumerGroupOffsets(group)
                            .partitionsToOffsetAndMetadata()
                            .get(6, TimeUnit.SECONDS);
            for (var entry : positions.entrySet()) {
                TopicPartition p = entry.getKey();
                if (group.equals(OWNERS.get(p.topic())))
                    trimPartition(p, entry.getValue().offset());
            }
        }
    }

    private void trimPartition(TopicPartition p, long committed) throws Exception {
        long start =
                admin.listOffsets(Map.of(p, OffsetSpec.earliest()))
                        .all()
                        .get(6, TimeUnit.SECONDS)
                        .get(p)
                        .offset();
        long confirmedBefore =
                db.queryForObject(
                        """
                        SELECT COALESCE(MAX(confirmed_before),0) FROM kafka_cleanup_progress
                        WHERE topic=? AND partition_id=?
                        """,
                        Long.class,
                        p.topic(),
                        p.partition());
        // The broker can expose older records again after restart. Their DB handoff is durable.
        long from = Math.min(committed, Math.max(start, confirmedBefore));
        var offsets =
                db.queryForList(
                        """
                        SELECT record_offset FROM processed_record WHERE topic=? AND partition_id=?
                        AND record_offset>=? AND record_offset<? ORDER BY record_offset LIMIT 2000
                        """,
                        Long.class,
                        p.topic(),
                        p.partition(),
                        from,
                        committed);
        long end = contiguousEnd(from, offsets);
        if (end > confirmedBefore) {
            db.update(
                    """
                    INSERT INTO kafka_cleanup_progress(topic,partition_id,confirmed_before)
                    VALUES(?,?,?) ON DUPLICATE KEY UPDATE confirmed_before=GREATEST(confirmed_before,?)
                    """,
                    p.topic(),
                    p.partition(),
                    end,
                    end);
        }
        if (end > start) {
            admin.deleteRecords(Map.of(p, RecordsToDelete.beforeOffset(end)))
                    .all()
                    .get(6, TimeUnit.SECONDS);
        }
        db.update(
                "DELETE FROM processed_record WHERE topic=? AND partition_id=? AND record_offset<?",
                p.topic(),
                p.partition(),
                end);
    }

    static long contiguousEnd(long start, List<Long> stored) {
        long next = start;
        for (long offset : stored) {
            if (offset != next) break;
            next++;
        }
        return next;
    }
}
