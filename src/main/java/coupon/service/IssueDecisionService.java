package coupon.service;

import coupon.infra.CampaignCache.Reason;
import coupon.model.Coupon;
import coupon.model.Events;
import coupon.repository.CampaignRepository;
import coupon.repository.CouponRepository;
import coupon.repository.IssueRequestRepository;
import coupon.repository.IssuedCouponRepository;
import coupon.repository.ProcessedRecordRepository;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;

@Service
@Profile("worker")
public class IssueDecisionService {
    private final CouponRepository coupons;
    private final CampaignRepository campaigns;
    private final IssuedCouponRepository issued;
    private final IssueRequestRepository requests;
    private final ProcessedRecordRepository records;

    public IssueDecisionService(CouponRepository coupons, CampaignRepository campaigns, IssuedCouponRepository issued,
                                IssueRequestRepository requests, ProcessedRecordRepository records) {
        this.coupons = coupons;
        this.campaigns = campaigns;
        this.issued = issued;
        this.requests = requests;
        this.records = records;
    }

    // The listener publishes the cache hint only after this transaction commits.
    @Transactional
    public Reason decide(Events.Issue request, Events.Message source) {
        var campaign = coupons.lockById(request.couponId());
        Reason closed = null;
        if (campaign.isPresent()) {
            Coupon coupon = campaign.get();
            if (coupon.issuedQuantity >= coupon.totalQuantity) closed = Reason.SOLD_OUT;
            else if (!Events.utc(source.acceptedMs()).isBefore(coupon.endDate)) closed = Reason.ENDED;
        }
        if (requests.find(request).isEmpty()) {
            if (campaign.isEmpty()) {
                requests.record(request, source, "NOT_FOUND", null);
            } else if (closed != null) {
                requests.record(request, source, "CLOSED", null);
            } else {
                closed = issueIfEligible(request, source, campaign.get());
            }
        }
        records.markStored(source);
        return closed;
    }

    private Reason issueIfEligible(Events.Issue request, Events.Message source, Coupon campaign) {
        var accepted = Events.utc(source.acceptedMs());
        if ("INACTIVE".equals(campaign.status) || accepted.isBefore(campaign.startDate)) {
            requests.record(request, source, "NOT_OPEN", null);
            return null;
        }
        var allocation = new Events.Allocation(request.couponId(), request.userId(),
                UUID.randomUUID().toString(), source.acceptedMs());
        var result = issued.insertOrFindDuplicate(allocation, campaign.validDays);
        if (result.alreadyIssued()) {
            requests.record(request, source, "DUPLICATE", result.issuedCouponId());
            return null;
        }
        if (!campaigns.incrementIssuedQuantity(request.couponId())) {
            throw new IllegalStateException("발급 한도 불일치");
        }
        requests.record(request, source, "ISSUED", result.issuedCouponId());
        return campaign.issuedQuantity + 1 == campaign.totalQuantity ? Reason.SOLD_OUT : null;
    }
}
