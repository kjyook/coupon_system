package coupon.service;

import coupon.infra.CampaignCache;
import coupon.infra.KafkaMessages;
import coupon.model.CouponRuleException;
import coupon.model.CouponViews.IssueResult;
import coupon.model.Events;
import coupon.repository.IssueRequestRepository;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;

@Service
@Profile("api")
public class CouponCommandService {
    private final CampaignCache closures;
    private final IssueRequestRepository requests;
    private final KafkaMessages messages;

    public CouponCommandService(CampaignCache closures, IssueRequestRepository requests, KafkaMessages messages) {
        this.closures = closures;
        this.requests = requests;
        this.messages = messages;
    }

    public IssueResult requestIssue(Events.Issue issue, boolean recoverPrevious) {
        if (closures.reason(issue.couponId()) != null) {
            if (recoverPrevious) {
                var original = requests.find(issue);
                if (original.isPresent()) return original.get();
            }
            throw new CouponRuleException(CouponRuleException.Reason.EVENT_CLOSED);
        }
        messages.publishIssue(issue);
        return IssueResult.pending(issue.requestId());
    }

    public void requestUse(Events.Use use) {
        messages.publishUse(use);
    }
}
