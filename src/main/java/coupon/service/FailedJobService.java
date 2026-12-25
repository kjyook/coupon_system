package coupon.service;

import coupon.infra.KafkaMessages;
import coupon.model.Events;
import coupon.repository.CampaignRepository;
import coupon.repository.IssueRequestRepository;
import coupon.repository.RecoveryJobRepository;
import coupon.repository.RecoveryJobRepository.OpenJob;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;

/** Operator decisions on isolated failures. Each accepted decision commits with its audit row. */
@Service
@Profile("api")
public class FailedJobService {
    public enum Outcome { ACCEPTED, NOT_FOUND, CONFLICT }

    private final RecoveryJobRepository jobs;
    private final CampaignRepository campaigns;
    private final IssueRequestRepository requests;
    private final KafkaMessages messages;

    public FailedJobService(RecoveryJobRepository jobs, CampaignRepository campaigns,
                            IssueRequestRepository requests, KafkaMessages messages) {
        this.jobs = jobs;
        this.campaigns = campaigns;
        this.requests = requests;
        this.messages = messages;
    }

    public List<OpenJob> open(long afterId, int limit) {
        return jobs.findOpen(afterId, limit);
    }

    /** Hands the job to the worker, which owns issuance. */
    @Transactional
    public Outcome retry(long id, String operator, String reason) {
        if (!jobs.requestRetry(id)) return refused(id);
        jobs.audit(id, operator, "RETRY", reason);
        return Outcome.ACCEPTED;
    }

    @Transactional
    public Outcome reject(long id, String operator, String reason) {
        var rejected = jobs.reject(id);
        if (rejected.isEmpty()) return refused(id);
        if (rejected.get().holdsSeat()) {
            var request = messages.read(rejected.get().payload(), Events.Issue.class);
            if (!campaigns.releaseHeldSeat(request.couponId()) || !requests.settleHeld(request, "REJECTED", null)) {
                throw new IllegalStateException("보류한 신청을 찾을 수 없음");
            }
        }
        jobs.audit(id, operator, "REJECT", reason);
        return Outcome.ACCEPTED;
    }

    private Outcome refused(long id) {
        return jobs.exists(id) ? Outcome.CONFLICT : Outcome.NOT_FOUND;
    }
}
