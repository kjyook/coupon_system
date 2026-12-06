package coupon.service;

import coupon.infra.KafkaMessages;
import coupon.infra.RedisAllocationStream;
import coupon.model.Events;
import coupon.repository.DatabaseAvailability;
import coupon.repository.RecoveryJobRepository;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;

@Service
@Profile("worker")
public class CouponProcessingService {
    private final KafkaMessages messages;
    private final RedisAllocationStream allocations;
    private final CouponFulfillmentService fulfillment;
    private final CouponRecoveryService recovery;
    private final RecoveryJobRepository recoveryJobs;
    private final DatabaseAvailability database;

    public CouponProcessingService(
            KafkaMessages messages, RedisAllocationStream allocations, CouponFulfillmentService fulfillment,
            CouponRecoveryService recovery, RecoveryJobRepository recoveryJobs, DatabaseAvailability database) {
        this.messages = messages;
        this.allocations = allocations;
        this.fulfillment = fulfillment;
        this.recovery = recovery;
        this.recoveryJobs = recoveryJobs;
        this.database = database;
    }

    public void forwardAllocations() {
        allocations.forward(messages::publishAllocation);
    }

    public void processIssue(Events.Message message) throws InterruptedException {
        finish(message);
    }

    public void processUse(Events.Message message) throws InterruptedException {
        try {
            fulfillment.registerUse(message);
        } catch (IllegalArgumentException malformed) {
            messages.publishFailure(message, CouponRecoveryService.reason(malformed));
            return;
        }
        finish(message);
    }

    private void finish(Events.Message message) throws InterruptedException {
        for (int attempt = 1; attempt <= 3; attempt++) {
            try {
                fulfillment.finish(message);
                return;
            } catch (RuntimeException failure) {
                if (database.unavailable(failure)) throw failure;
                if (attempt == 3) {
                    messages.publishFailure(message, CouponRecoveryService.reason(failure));
                } else {
                    Thread.sleep(1000L * attempt);
                }
            }
        }
    }

    public void receiveFailure(Events.Message message) {
        recovery.register(message, messages.read(message.value(), Events.Failure.class));
    }

    public void recoverDueJobs() {
        for (var job : recoveryJobs.findDue()) {
            try {
                recovery.replay(job);
            } catch (RuntimeException failure) {
                if (database.unavailable(failure)) throw failure;
                recovery.delay(job, failure);
            }
        }
    }
}
