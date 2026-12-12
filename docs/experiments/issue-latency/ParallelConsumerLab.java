package coupon.worker;

import coupon.infra.CampaignCache;
import coupon.infra.KafkaMessages;
import coupon.model.Events;
import coupon.service.IssueDecisionService;
import io.confluent.parallelconsumer.ParallelConsumerOptions;
import io.confluent.parallelconsumer.ParallelStreamProcessor;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.record.TimestampType;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;

// Compiled only into the comparison image. All workers call the same DB decision transaction.
@Component
@Profile("worker")
final class ParallelConsumerLab {
    private final ParallelStreamProcessor<String, String> processor;
    private final KafkaMessages messages;
    private final IssueDecisionService decisions;
    private final CampaignCache cache;

    ParallelConsumerLab(ConsumerFactory<String, String> factory, KafkaMessages messages,
                        IssueDecisionService decisions, CampaignCache cache) {
        this.messages = messages;
        this.decisions = decisions;
        this.cache = cache;
        var config = new HashMap<>(factory.getConfigurationProperties());
        config.put(ConsumerConfig.GROUP_ID_CONFIG, KafkaMessages.ISSUE_GROUP);
        config.put(ConsumerConfig.CLIENT_ID_CONFIG, "issue-parallel-lab");
        config.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 2);
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        var options = ParallelConsumerOptions.<String, String>builder()
                .consumer(new KafkaConsumer<>(config))
                .ordering(ParallelConsumerOptions.ProcessingOrder.KEY)
                .maxConcurrency(4)
                .commitMode(ParallelConsumerOptions.CommitMode.PERIODIC_CONSUMER_SYNC)
                .commitInterval(Duration.ofMillis(100))
                .build();
        processor = ParallelStreamProcessor.createEosStreamProcessor(options);
    }

    @PostConstruct
    void start() {
        processor.subscribe(List.of(Events.ISSUE_REQUEST));
        processor.poll(context -> {
            var record = context.getSingleConsumerRecord();
            var request = messages.read(record.value(), Events.Issue.class);
            if (request == null || request.couponId() <= 0 || request.userId() <= 0 ||
                    !Events.validRequestId(request.requestId()) ||
                    !Long.toString(request.couponId()).equals(record.key()) ||
                    record.timestampType() != TimestampType.LOG_APPEND_TIME) {
                throw new IllegalArgumentException("invalid lab application");
            }
            var source = new Events.Message(record.topic(), record.partition(), record.offset(),
                    record.key(), null, record.timestamp());
            var closure = decisions.decide(request, source);
            if (closure != null) cache.markClosed(request.couponId(), closure);
        });
    }

    @PreDestroy
    void stop() { processor.close(); }
}
