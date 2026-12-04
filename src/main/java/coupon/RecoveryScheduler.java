package coupon;

import org.springframework.context.annotation.Profile;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@Profile("worker")
class RecoveryScheduler {
    private final Recovery recovery;
    private final KafkaWorker worker;

    RecoveryScheduler(Recovery recovery, KafkaWorker worker) {
        this.recovery = recovery;
        this.worker = worker;
    }

    @Scheduled(fixedDelay = 3000)
    void recover() {
        for (var job : recovery.due()) {
            try {
                recovery.replay(job);
            } catch (RuntimeException e) {
                if (worker.databaseUnavailable(e)) throw e;
                recovery.delay(job, e);
            }
        }
    }
}
