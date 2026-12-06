package coupon.service;

import coupon.infra.KafkaMessages;
import coupon.model.Events;
import coupon.repository.CampaignRepository;
import coupon.repository.CouponRepository;
import coupon.repository.CouponUsageRepository;
import coupon.repository.IssuedCouponRepository;
import coupon.repository.IssuedCouponRepository.CouponLockedException;
import coupon.repository.IssuedCouponRepository.OwnedCoupon;
import coupon.repository.ProcessedRecordRepository;
import coupon.repository.UseRequestRepository;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
@Profile("worker")
public class CouponFulfillmentService {
    private final CampaignRepository campaigns;
    private final CouponRepository coupons;
    private final IssuedCouponRepository issuedCoupons;
    private final UseRequestRepository requests;
    private final CouponUsageRepository usage;
    private final ProcessedRecordRepository records;
    private final KafkaMessages messages;

    public CouponFulfillmentService(
            CampaignRepository campaigns, CouponRepository coupons, IssuedCouponRepository issuedCoupons,
            UseRequestRepository requests, CouponUsageRepository usage, ProcessedRecordRepository records,
            KafkaMessages messages) {
        this.campaigns = campaigns;
        this.coupons = coupons;
        this.issuedCoupons = issuedCoupons;
        this.requests = requests;
        this.usage = usage;
        this.records = records;
        this.messages = messages;
    }

    // Bind the first append time and inputs before a record can leave its original partition.
    @Transactional
    public void registerUse(Events.Message message) {
        var use = messages.read(message.value(), Events.Use.class);
        if (use == null || use.userId() <= 0 || use.issuedCouponId() <= 0
                || use.orderId() <= 0 || use.orderAmount() <= 0 || !Events.Use.validRequestId(use.requestId())) {
            throw new IllegalArgumentException("잘못된 사용 요청");
        }
        if (!messages.isOriginalUsePartition(message, use)) {
            throw new IllegalArgumentException("사용 요청 파티션 또는 키 불일치");
        }
        requests.register(use, message);
    }

    @Transactional
    public void finish(Events.Message message) {
        switch (message.topic()) {
            case Events.ISSUE -> issue(messages.read(message.value(), Events.Allocation.class));
            case Events.USE -> redeem(messages.read(message.value(), Events.Use.class));
            default -> throw new IllegalArgumentException("알 수 없는 원본 토픽");
        }
        records.markStored(message);
    }

    private void issue(Events.Allocation allocation) {
        int validDays = campaigns.lockAndReadValidDays(allocation.couponId());
        var previous = issuedCoupons.findAllocation(allocation.couponId(), allocation.userId());
        if (previous.isPresent()) {
            if (!previous.get().allocationId().equals(allocation.allocationId())) {
                throw new IllegalStateException("배정 번호 불일치");
            }
            return;
        }

        var issuedAt = campaigns.currentTime();
        issuedCoupons.insert(allocation, issuedAt, issuedAt.plusDays(validDays));
        if (!campaigns.incrementIssuedQuantity(allocation.couponId())) {
            throw new IllegalStateException("발급 한도 불일치");
        }
    }

    private void redeem(Events.Use use) {
        var request = requests.lock(use);
        // A conflicting submission must leave the first request's inputs and result intact.
        if (!request.matches(use) || !"PROCESSING".equals(request.state())) return;

        OwnedCoupon owned;
        try {
            owned = issuedCoupons.lockForUse(request.issuedCouponId()).orElse(null);
        } catch (CouponLockedException e) {
            requests.reject(use, "COUPON_BUSY");
            return;
        }
        if (owned == null) {
            requests.reject(use, "NOT_FOUND");
            return;
        }
        if (owned.userId() != use.userId()) {
            requests.reject(use, "NOT_OWNER");
            return;
        }
        if ("USED".equals(owned.status())) {
            var previous = usage.findMatchingUse(use);
            if (previous.isEmpty()) {
                requests.reject(use, "ALREADY_USED");
            } else {
                var result = previous.get();
                requests.complete(use, result.discount(), result.usedAt());
            }
            return;
        }
        if (!"ISSUED".equals(owned.status())) {
            requests.reject(use, owned.status());
            return;
        }
        var acceptedAt = request.acceptedAt();
        if (acceptedAt.isBefore(owned.issuedAt()) || !acceptedAt.isBefore(owned.expiredAt())) {
            requests.reject(use, "EXPIRED");
            return;
        }

        var coupon = coupons.findById(owned.couponId()).orElseThrow();
        if (coupon.minOrderAmount != null && request.orderAmount() < coupon.minOrderAmount) {
            requests.reject(use, "MIN_ORDER_AMOUNT");
            return;
        }
        long discount = coupon.discount(request.orderAmount());
        issuedCoupons.markUsed(request.issuedCouponId(), acceptedAt);
        usage.recordUse(use, discount, acceptedAt);
        requests.complete(use, discount, acceptedAt);
    }
}
