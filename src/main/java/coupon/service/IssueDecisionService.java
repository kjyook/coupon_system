package coupon.service;

import coupon.infra.CampaignCache.Reason;
import coupon.model.Events;
import coupon.repository.CampaignRepository;
import coupon.repository.CouponRepository;
import coupon.repository.IssueRequestRepository;
import coupon.repository.IssuedCouponRepository;
import coupon.repository.ProcessedRecordRepository;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;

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

    public static final int MAX_BATCH = 32;
    public record Entry(Events.Issue request, Events.Message source) {}

    // One transaction for one FIFO prefix. Replayed records still need their own cleanup proof.
    @Transactional
    public Reason decide(List<Entry> batch) {
        if (batch.isEmpty() || batch.size() > MAX_BATCH) throw new IllegalArgumentException("invalid batch size");
        long id = batch.get(0).request().couponId();
        int partition = batch.get(0).source().partition();
        long previous = -1;
        var users = new LinkedHashSet<Long>();
        for (var entry : batch) {
            var source = entry.source();
            if (entry.request().couponId() != id || source.partition() != partition
                    || !Events.ISSUE_REQUEST.equals(source.topic()) || source.offset() <= previous) {
                throw new IllegalArgumentException("expected one ordered coupon lane");
            }
            previous = source.offset();
            users.add(entry.request().userId());
        }

        var coupon = coupons.lockById(id).orElse(null);
        var seen = new HashSet<>(requests.recorded(id, batch.stream().map(Entry::request).toList()));
        var owners = new HashMap<Long, Long>();
        if (coupon != null && coupon.issuedQuantity < coupon.totalQuantity) {
            owners.putAll(issued.findOwners(id, users));
        }
        var winners = new LinkedHashSet<Long>();
        var results = new LinkedHashMap<Entry, String>();
        Reason closure = null;
        for (var entry : batch) {
            var request = entry.request();
            var at = Events.utc(entry.source().acceptedMs());
            if (coupon != null) {
                if (coupon.issuedQuantity + winners.size() >= coupon.totalQuantity) closure = Reason.SOLD_OUT;
                else if (!at.isBefore(coupon.endDate)) closure = Reason.ENDED;
            }
            if (!seen.add(request)) continue;
            String state;
            if (coupon == null) state = "NOT_FOUND";
            else if (closure == Reason.SOLD_OUT || !at.isBefore(coupon.endDate)) state = "CLOSED";
            else if ("INACTIVE".equals(coupon.status) || at.isBefore(coupon.startDate)) state = "NOT_OPEN";
            else if (owners.containsKey(request.userId()) || !winners.add(request.userId())) state = "DUPLICATE";
            else state = "ISSUED";
            results.put(entry, state);
        }

        if (!winners.isEmpty()) {
            issued.insertWinners(id, winners, coupon.validDays);
            // Resolve real IDs, including duplicates pointing to a winner earlier in this batch.
            owners.putAll(issued.findOwners(id, winners));
            if (!campaigns.incrementIssuedQuantity(id, winners.size())) {
                throw new IllegalStateException("발급 한도 불일치");
            }
            if (coupon.issuedQuantity + winners.size() == coupon.totalQuantity) closure = Reason.SOLD_OUT;
        }
        requests.recordAll(results.entrySet().stream().map(row -> {
            Entry item = row.getKey();
            Long owned = switch (row.getValue()) {
                case "ISSUED", "DUPLICATE" -> Objects.requireNonNull(owners.get(item.request().userId()));
                default -> null;
            };
            return new IssueRequestRepository.Decision(item.request(), item.source(), row.getValue(), owned);
        }).toList());
        records.markAllStored(batch.stream().map(Entry::source).toList());
        return closure;
    }
}
