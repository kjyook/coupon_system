package coupon.worker;

import coupon.service.CouponProcessingService;
import coupon.service.KafkaLogCleanupService;
import org.springframework.context.annotation.Profile;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@Profile("worker")
class CouponJobs {
    private final CouponProcessingService processing;
    private final KafkaLogCleanupService cleanup;

    CouponJobs(CouponProcessingService processing, KafkaLogCleanupService cleanup) {
        this.processing = processing;
        this.cleanup = cleanup;
    }

    @Scheduled(fixedDelay = 1000)
    void forwardAllocations() {
        processing.forwardAllocations();
    }

    @Scheduled(fixedDelay = 3000)
    void recoverDueJobs() {
        processing.recoverDueJobs();
    }

    @Scheduled(initialDelay = 15000, fixedDelay = 10000)
    void trimKafkaLog() throws Exception {
        cleanup.trim();
    }
}
