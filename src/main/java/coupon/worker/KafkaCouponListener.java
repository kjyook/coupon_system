package coupon.worker;

import coupon.infra.KafkaMessages;
import coupon.model.Events;
import coupon.service.CouponProcessingService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
@Profile("worker")
class KafkaCouponListener {
    private final CouponProcessingService processing;

    KafkaCouponListener(CouponProcessingService processing) {
        this.processing = processing;
    }

    @KafkaListener(topics = Events.ISSUE, groupId = KafkaMessages.ISSUE_GROUP, concurrency = "2")
    void issue(ConsumerRecord<String, String> record) throws InterruptedException {
        processing.processIssue(envelope(record));
    }

    @KafkaListener(topics = Events.USE, groupId = KafkaMessages.USE_GROUP, concurrency = "2")
    void use(ConsumerRecord<String, String> record) throws InterruptedException {
        processing.processUse(envelope(record));
    }

    @KafkaListener(topics = {Events.ISSUE_DLT, Events.USE_DLT}, groupId = KafkaMessages.DLT_GROUP)
    void receiveFailure(ConsumerRecord<String, String> record) {
        processing.receiveFailure(envelope(record));
    }

    private static Events.Message envelope(ConsumerRecord<String, String> record) {
        return new Events.Message(record.topic(), record.partition(), record.offset(),
                record.key(), record.value(), record.timestamp());
    }
}
