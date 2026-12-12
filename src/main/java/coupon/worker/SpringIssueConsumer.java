package coupon.worker;

import coupon.infra.KafkaMessages;
import coupon.model.Events;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.TopicPartition;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.AcknowledgingConsumerAwareMessageListener;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.ConsumerAwareRebalanceListener;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.CommonErrorHandler;

import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;

@Configuration(proxyBeanMethods = false)
@Profile("worker")
@ConditionalOnProperty(name = "coupon.issue-mode", havingValue = "spring")
class SpringIssueConsumer {
    @Bean
    ConcurrentMessageListenerContainer<String, String> springIssueComparison(
            ConsumerFactory<String, String> factory, IssueDispatcher dispatcher, CommonErrorHandler errors) {
        var settings = new ContainerProperties(Events.ISSUE_REQUEST);
        settings.setGroupId(KafkaMessages.ISSUE_GROUP);
        settings.setClientId("issue-async");
        settings.setAckMode(ContainerProperties.AckMode.MANUAL);
        settings.setAsyncAcks(true);
        settings.setPollTimeout(100);
        var overrides = new Properties();
        overrides.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, dispatcher.pollSize);
        settings.setKafkaConsumerProperties(overrides);

        // Rebalance callbacks and record delivery run on each child's consumer thread.
        var assignments = ThreadLocal.withInitial(() -> new HashMap<TopicPartition, IssueDispatcher.Assignment>());
        settings.setConsumerRebalanceListener(new ConsumerAwareRebalanceListener() {
            @Override
            public void onPartitionsAssigned(Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
                for (var tp : partitions) assignments.get().computeIfAbsent(tp, unused -> dispatcher.new Assignment());
            }

            @Override
            public void onPartitionsRevokedBeforeCommit(Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
                Map<TopicPartition, IssueDispatcher.Assignment> current = assignments.get();
                for (var tp : partitions) {
                    var old = current.remove(tp);
                    if (old != null) old.close();
                }
                if (current.isEmpty()) assignments.remove();
            }

            @Override
            public void onPartitionsLost(Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
                onPartitionsRevokedBeforeCommit(consumer, partitions);
            }
        });
        settings.setMessageListener((AcknowledgingConsumerAwareMessageListener<String, String>) (record, ack, consumer) ->
                assignments.get().get(new TopicPartition(record.topic(), record.partition())).submit(record, ack::acknowledge));
        var container = new ConcurrentMessageListenerContainer<>(factory, settings);
        container.setConcurrency(2);
        container.setCommonErrorHandler(errors);
        return container;
    }
}
