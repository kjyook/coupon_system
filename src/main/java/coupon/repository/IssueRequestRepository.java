package coupon.repository;

import coupon.model.CouponViews.IssueResult;
import coupon.model.Events;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;

@Repository
public class IssueRequestRepository {
    private final JdbcTemplate db;

    public IssueRequestRepository(JdbcTemplate db) {
        this.db = db;
    }

    public Optional<IssueResult> find(Events.Issue request) {
        return db.query("""
                SELECT state, issued_coupon_id, accepted_at FROM issue_request
                WHERE coupon_id=? AND user_id=? AND request_id=?
                """, (rs, row) -> new IssueResult(request.requestId(), rs.getString("state"),
                rs.getObject("issued_coupon_id", Long.class), rs.getObject("accepted_at", LocalDateTime.class)),
                request.couponId(), request.userId(), request.requestId()).stream().findFirst();
    }

    public Optional<String> latestState(long couponId, long userId) {
        return db.queryForList("""
                SELECT state FROM issue_request WHERE coupon_id=? AND user_id=?
                ORDER BY source_offset DESC LIMIT 1
                """, String.class, couponId, userId).stream().findFirst();
    }

    public Set<Events.Issue> recorded(long couponId, List<Events.Issue> requests) {
        var args = new ArrayList<Object>();
        args.add(couponId);
        for (var request : requests) Collections.addAll(args, request.userId(), request.requestId());
        var seen = new HashSet<Events.Issue>();
        db.query("SELECT user_id,request_id FROM issue_request WHERE coupon_id=? AND (user_id,request_id) IN ("
                        + String.join(",", Collections.nCopies(requests.size(), "(?,?)")) + ")",
                rs -> { seen.add(new Events.Issue(couponId, rs.getLong(1), rs.getString(2))); }, args.toArray());
        return seen;
    }

    public Set<Long> heldUsers(long couponId, Set<Long> users) {
        var args = new ArrayList<Object>();
        args.add(couponId);
        args.addAll(users);
        return new HashSet<>(db.queryForList("SELECT user_id FROM issue_request WHERE coupon_id=? AND user_id IN ("
                + String.join(",", Collections.nCopies(users.size(), "?")) + ") AND state='HELD'",
                Long.class, args.toArray()));
    }

    public boolean settleHeld(Events.Issue request, String state, Long ownedId) {
        return db.update("""
                UPDATE issue_request SET state=?, issued_coupon_id=?
                WHERE coupon_id=? AND user_id=? AND request_id=? AND state='HELD'
                """, state, ownedId, request.couponId(), request.userId(), request.requestId()) == 1;
    }

    public record Decision(Events.Issue request, Events.Message source, String state, Long ownedId) {}

    public void recordAll(List<Decision> decisions) {
        if (decisions.isEmpty()) return;
        var args = new ArrayList<Object>();
        for (var decision : decisions) {
            var r = decision.request();
            var source = decision.source();
            Collections.addAll(args, r.couponId(), r.userId(), r.requestId(), decision.state(), decision.ownedId(),
                    source.partition(), source.offset(), Events.utc(source.acceptedMs()));
        }
        db.update("""
                INSERT INTO issue_request(coupon_id,user_id,request_id,state,issued_coupon_id,
                    source_partition,source_offset,accepted_at) VALUES
                """ + String.join(",", Collections.nCopies(decisions.size(), "(?,?,?,?,?,?,?,?)")), args.toArray());
    }
}
