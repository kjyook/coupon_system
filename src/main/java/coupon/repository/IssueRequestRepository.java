package coupon.repository;

import coupon.model.CouponViews.IssueResult;
import coupon.model.Events;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.time.LocalDateTime;
import java.util.Optional;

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

    public void record(Events.Issue request, Events.Message source, String state, Long issuedCouponId) {
        db.update("""
                INSERT INTO issue_request(coupon_id,user_id,request_id,state,issued_coupon_id,
                    source_partition,source_offset,accepted_at) VALUES(?,?,?,?,?,?,?,?)
                """, request.couponId(), request.userId(), request.requestId(), state, issuedCouponId,
                source.partition(), source.offset(), Events.utc(source.acceptedMs()));
    }
}
