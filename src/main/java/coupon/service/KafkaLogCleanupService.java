package coupon.service;

import coupon.infra.KafkaLog;
import coupon.infra.KafkaMessages;
import coupon.model.Events;
import coupon.repository.ProcessedRecordRepository;
import org.apache.kafka.common.TopicPartition;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.Map;
import java.util.TreeSet;

@Service
@Profile("worker")
public class KafkaLogCleanupService {
    private static final Map<String, String> OWNERS = Map.of(
            Events.ISSUE_REQUEST, KafkaMessages.ISSUE_GROUP,
            Events.ISSUE, KafkaMessages.ISSUE_GROUP,
            Events.USE, KafkaMessages.USE_GROUP,
            Events.ISSUE_DLT, KafkaMessages.DLT_GROUP,
            Events.USE_DLT, KafkaMessages.DLT_GROUP);

    private final KafkaLog log;
    private final ProcessedRecordRepository records;

    public KafkaLogCleanupService(KafkaLog log, ProcessedRecordRepository records) {
        this.log = log;
        this.records = records;
    }

    public void trim() throws Exception {
        for (String group : new TreeSet<>(OWNERS.values())) {
            for (var entry : log.committed(group).entrySet()) {
                TopicPartition partition = entry.getKey();
                if (group.equals(OWNERS.get(partition.topic()))) {
                    trimPartition(partition, entry.getValue().offset());
                }
            }
        }
    }

    private void trimPartition(TopicPartition partition, long committed) throws Exception {
        String topic = partition.topic();
        int partitionId = partition.partition();
        long start = log.earliest(partition);
        long confirmedBefore = records.confirmedBefore(topic, partitionId);
        // The broker can expose older records again after restart. Their DB handoff is durable.
        long from = Math.min(committed, Math.max(start, confirmedBefore));
        long end = contiguousEnd(from, records.storedOffsets(topic, partitionId, from, committed));

        if (end > confirmedBefore) records.advanceConfirmedBefore(topic, partitionId, end);
        if (end > start) log.deleteBefore(partition, end);
        records.forgetBefore(topic, partitionId, end);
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
