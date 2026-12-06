package coupon.worker;

import coupon.service.CouponCampaignService;
import coupon.service.CouponProcessingService;
import coupon.service.KafkaLogCleanupService;
import org.springframework.context.annotation.Profile;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@Profile("worker")
class CouponJobs {
    private final CouponCampaignService campaigns;
    private final CouponProcessingService processing;
    private final KafkaLogCleanupService cleanup;

    CouponJobs(CouponCampaignService campaigns, CouponProcessingService processing, KafkaLogCleanupService cleanup) {
        this.campaigns = campaigns;
        this.processing = processing;
        this.cleanup = cleanup;
    }

    @Scheduled(fixedDelay = 2000)
    void prepareCampaigns() {
        campaigns.prepareNewEvents();
    }

    @Scheduled(fixedDelay = 50)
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
