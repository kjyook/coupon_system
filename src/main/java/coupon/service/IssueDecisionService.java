package coupon.service;

import coupon.infra.CampaignCache.Reason;
import coupon.model.Events;
import coupon.repository.CampaignRepository;
import coupon.repository.CouponRepository;
import coupon.repository.IssueRequestRepository;
import coupon.repository.IssuedCouponRepository;
import coupon.repository.ProcessedRecordRepository;
import coupon.repository.RecoveryJobRepository;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

@Service
@Profile("worker")
public class IssueDecisionService {
    private final CouponRepository coupons;
    private final CampaignRepository campaigns;
    private final IssuedCouponRepository issued;
    private final IssueRequestRepository requests;
    private final ProcessedRecordRepository records;
    private final RecoveryJobRepository jobs;

    public IssueDecisionService(CouponRepository coupons, CampaignRepository campaigns, IssuedCouponRepository issued,
                                IssueRequestRepository requests, ProcessedRecordRepository records,
                                RecoveryJobRepository jobs) {
        this.coupons = coupons;
        this.campaigns = campaigns;
        this.issued = issued;
        this.requests = requests;
        this.records = records;
        this.jobs = jobs;
    }

    public static final int MAX_BATCH = 32;
    public record Entry(Events.Issue request, Events.Message source) {}

    // One transaction for one FIFO prefix. Replayed records still need their own cleanup proof.
    @Transactional
    public Reason decide(List<Entry> batch) {
        return settle(batch, null);
    }

    /**
     * Sets one repeatedly failing application aside so that later ones can continue. An applicant who should
     * have won keeps a seat. The seat, the failure and the processed offset commit together or not at all.
     */
    @Transactional
    public Reason isolate(Entry entry, String error) {
        return settle(List.of(entry), Objects.requireNonNull(error));
    }

    /** The record names no trustworthy applicant. Keep the original text and move on. */
    @Transactional
    public void skipUnreadable(Events.Message source, String error) {
        jobs.registerUnreadable(new Events.Failure(source, error));
        records.markStored(source);
    }

    @Transactional
    public void issueHeld(Events.Issue request) {
        long id = request.couponId();
        int validDays = campaigns.lockAndReadValidDays(id);
        var winner = Set.of(request.userId());
        issued.insertWinners(id, winner, validDays);
        Long owned = issued.findOwners(id, winner).get(request.userId());
        if (!campaigns.issueHeldSeat(id) || !requests.settleHeld(request, "ISSUED", owned)) {
            throw new IllegalStateException("보류한 신청을 찾을 수 없음");
        }
    }

    private Reason settle(List<Entry> batch, String heldFor) {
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
        // A held applicant owns nothing yet, but must not take a second seat under another request ID.
        Set<Long> held = Set.of();
        if (coupon != null && coupon.taken() < coupon.totalQuantity) {
            owners.putAll(issued.findOwners(id, users));
            if (coupon.heldQuantity > 0) held = requests.heldUsers(id, users);
        }
        var winners = new LinkedHashSet<Long>();
        var results = new LinkedHashMap<Entry, String>();
        Reason closure = null;
        for (var entry : batch) {
            var request = entry.request();
            var at = Events.utc(entry.source().acceptedMs());
            if (coupon != null) {
                if (coupon.taken() + winners.size() >= coupon.totalQuantity) closure = Reason.SOLD_OUT;
                else if (!at.isBefore(coupon.endDate)) closure = Reason.ENDED;
            }
            if (!seen.add(request)) continue;
            String state;
            if (coupon == null) state = "NOT_FOUND";
            else if (closure == Reason.SOLD_OUT || !at.isBefore(coupon.endDate)) state = "CLOSED";
            else if ("INACTIVE".equals(coupon.status) || at.isBefore(coupon.startDate)) state = "NOT_OPEN";
            else if (owners.containsKey(request.userId()) || held.contains(request.userId())
                    || !winners.add(request.userId())) state = "DUPLICATE";
            else state = heldFor == null ? "ISSUED" : "HELD";
            results.put(entry, state);
        }

        if (!winners.isEmpty()) {
            boolean seated;
            if (heldFor == null) {
                issued.insertWinners(id, winners, coupon.validDays);
                // Resolve real IDs, including duplicates pointing to a winner earlier in this batch.
                owners.putAll(issued.findOwners(id, winners));
                seated = campaigns.incrementIssuedQuantity(id, winners.size());
            } else {
                jobs.registerHeldIssue(new Events.Failure(batch.get(0).source(), heldFor));
                seated = campaigns.holdSeat(id);
            }
            if (!seated) throw new IllegalStateException("발급 한도 불일치");
            if (coupon.taken() + winners.size() == coupon.totalQuantity) closure = Reason.SOLD_OUT;
        }
        var stillHeld = held;
        requests.recordAll(results.entrySet().stream().map(row -> {
            Entry item = row.getKey();
            Long owned = switch (row.getValue()) {
                case "ISSUED" -> Objects.requireNonNull(owners.get(item.request().userId()));
                case "DUPLICATE" -> stillHeld.contains(item.request().userId()) ? null
                        : Objects.requireNonNull(owners.get(item.request().userId()));
                default -> null;
            };
            return new IssueRequestRepository.Decision(item.request(), item.source(), row.getValue(), owned);
        }).toList());
        records.markAllStored(batch.stream().map(Entry::source).toList());
        return closure;
    }
}
