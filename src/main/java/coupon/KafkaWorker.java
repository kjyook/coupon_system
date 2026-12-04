package coupon;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.context.annotation.*;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.*;
import org.springframework.stereotype.Component;
import org.springframework.util.backoff.FixedBackOff;

import java.sql.SQLException;

@Configuration
@Profile("worker")
class KafkaRetryConfiguration {
    @Bean
    CommonErrorHandler keepOffsetOnFailure() {
        var handler =
                new DefaultErrorHandler(new FixedBackOff(2000, FixedBackOff.UNLIMITED_ATTEMPTS));
        handler.setClassifications(java.util.Map.of(Exception.class, true), true);
        return handler;
    }
}

@Component
@Profile("worker")
class KafkaWorker {
    static final String ISSUE_GROUP = "coupon-issuance";
    static final String USE_GROUP = "coupon-redemption";
    static final String DLT_GROUP = "coupon-recovery";
    private final Messaging messages;
    private final Fulfillment fulfillment;
    private final Recovery recovery;
    private final JdbcTemplate db;

    KafkaWorker(Messaging messages, Fulfillment fulfillment, Recovery recovery, JdbcTemplate db) {
        this.messages = messages;
        this.fulfillment = fulfillment;
        this.recovery = recovery;
        this.db = db;
    }

    static Events.Message envelope(ConsumerRecord<String, String> r) {
        return new Events.Message(
                r.topic(), r.partition(), r.offset(), r.key(), r.value(), r.timestamp());
    }

    @KafkaListener(topics = Events.ISSUE, groupId = ISSUE_GROUP, concurrency = "2")
    void issue(ConsumerRecord<String, String> record) throws InterruptedException {
        process(envelope(record));
    }

    @KafkaListener(topics = Events.USE, groupId = USE_GROUP, concurrency = "2")
    void use(ConsumerRecord<String, String> record) throws InterruptedException {
        var job = envelope(record);
        try {
            fulfillment.registerUse(job);
        } catch (IllegalArgumentException malformed) {
            deadLetter(job, malformed);
            return;
        }
        process(job);
    }

    private void process(Events.Message record) throws InterruptedException {
        for (int attempt = 1; attempt <= 3; attempt++) {
            try {
                fulfillment.finish(record);
                return;
            } catch (RuntimeException e) {
                if (databaseUnavailable(e)) throw e;
                if (attempt == 3) deadLetter(record, e);
                else Thread.sleep(1000L * attempt);
            }
        }
    }

    boolean databaseUnavailable(RuntimeException e) {
        for (Throwable cause = e; cause != null; cause = cause.getCause()) {
            if (cause instanceof java.sql.SQLTransientConnectionException
                    || cause instanceof SQLException sql
                            && sql.getSQLState() != null
                            && sql.getSQLState().startsWith("08")) return true;
        }
        // A database-wide outage must never consume an individual record's retry allowance.
        try {
            db.queryForObject("SELECT 1", Integer.class);
            return false;
        } catch (RuntimeException down) {
            return true;
        }
    }

    private void deadLetter(Events.Message record, RuntimeException failure) {
        messages.send(
                record.topic() + ".dlt",
                record.key(),
                new Events.Failure(record, Recovery.reason(failure)));
    }

    @KafkaListener(
            topics = {"coupon.issue.dlt", "coupon.use.dlt"},
            groupId = DLT_GROUP)
    void receiveFailure(ConsumerRecord<String, String> record) {
        recovery.register(envelope(record), messages.read(record.value(), Events.Failure.class));
    }
}
