package coupon;

import org.springframework.context.annotation.Profile;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.*;

import java.time.*;
import java.util.*;

@RestController
@RequestMapping("/api/coupons")
@Profile("api")
class CouponApi {
    private final Stock stock;
    private final CouponRepository coupons;
    private final JdbcTemplate db;
    private final Messaging kafka;

    CouponApi(Stock stock, CouponRepository coupons, JdbcTemplate db, Messaging kafka) {
        this.stock = stock;
        this.coupons = coupons;
        this.db = db;
        this.kafka = kafka;
    }

    private static void positive(long value) {
        if (value <= 0) throw new ApiException(400, "양의 정수가 필요합니다.");
    }

    @GetMapping("/available")
    ApiResponse available() {
        var now = LocalDateTime.now(ZoneOffset.UTC);
        var entries = new ArrayList<Map<String, Object>>();
        for (Coupon c :
                coupons
                        .findByStatusAndStockPublishedTrueAndStartDateLessThanEqualAndEndDateGreaterThanOrderById(
                                "ACTIVE", now, now)) {
            int remaining = stock.remaining(c.id);
            if (remaining > 0) entries.add(Map.of("coupon", c, "remaining", remaining));
        }
        return ApiResponse.ok(entries);
    }

    @GetMapping("/{id}/stock")
    ApiResponse stock(@PathVariable("id") long id) {
        return ApiResponse.ok(Map.of("couponId", id, "remaining", stock.remaining(id)));
    }

    @PostMapping("/{id}/issue")
    ResponseEntity<ApiResponse> issue(
            @PathVariable("id") long id, @RequestHeader("X-User-Id") long user) {
        positive(user);
        var allocation = stock.allocate(id, user);
        return ResponseEntity.accepted()
                .body(
                        ApiResponse.ok(
                                Map.of(
                                        "couponId",
                                        id,
                                        "allocationId",
                                        allocation,
                                        "status",
                                        "PROCESSING")));
    }

    @GetMapping("/{id}/issue-status")
    ApiResponse issueStatus(@PathVariable("id") long id, @RequestHeader("X-User-Id") long user) {
        positive(user);
        var owned =
                db.queryForList(
                        """
                        SELECT id AS issuedCouponId, allocation_id AS allocationId, 'ISSUED' AS status
                        FROM issued_coupon WHERE coupon_id=? AND user_id=?
                        """,
                        id,
                        user);
        if (!owned.isEmpty()) return ApiResponse.ok(owned.get(0));
        String allocation = stock.allocation(id, user);
        if (allocation == null) return ApiResponse.ok(Map.of("status", "NOT_APPLIED"));
        return ApiResponse.ok(Map.of("allocationId", allocation, "status", "PROCESSING"));
    }

    @GetMapping({"/users/{id}", "/users/{id}/usable"})
    ApiResponse wallet(
            @PathVariable("id") long id,
            @RequestHeader("X-User-Id") long user,
            jakarta.servlet.http.HttpServletRequest request) {
        positive(user);
        if (id != user) throw new ApiException(403, "본인의 쿠폰만 조회할 수 있습니다.");
        String query =
                """
                SELECT i.id AS issuedCouponId, i.coupon_id AS couponId, c.name, i.allocation_id AS allocationId,
                       i.issued_at AS issuedAt, i.expired_at AS expiredAt, i.used_at AS usedAt,
                       CASE WHEN i.status='ISSUED' AND i.expired_at<=UTC_TIMESTAMP(3) THEN 'EXPIRED'
                            ELSE i.status END AS status
                FROM issued_coupon i JOIN coupon c ON c.id=i.coupon_id WHERE i.user_id=?
                """;
        if (request.getRequestURI().endsWith("/usable"))
            query += " AND i.status='ISSUED' AND i.expired_at>UTC_TIMESTAMP(3)";
        return ApiResponse.ok(db.queryForList(query + " ORDER BY i.id", id));
    }

    record UseInput(String requestId, long orderId, long orderAmount) {}

    @PostMapping("/{id}/use")
    ResponseEntity<ApiResponse> use(
            @PathVariable("id") long id,
            @RequestHeader("X-User-Id") long user,
            @RequestBody UseInput body) {
        positive(user);
        positive(id);
        positive(body.orderId);
        positive(body.orderAmount);
        if (body.requestId == null || !body.requestId.matches("[a-zA-Z0-9_-]{1,64}"))
            throw new ApiException(400, "올바른 요청 번호가 필요합니다.");
        var command = new Events.Use(user, id, body.requestId, body.orderId, body.orderAmount);
        kafka.send(Events.USE, command.key(), command);
        return ResponseEntity.accepted()
                .body(ApiResponse.ok(Map.of("requestId", body.requestId, "status", "PROCESSING")));
    }

    @GetMapping("/use-requests/{requestId}")
    ApiResponse useStatus(
            @PathVariable("requestId") String requestId, @RequestHeader("X-User-Id") long user) {
        positive(user);
        var results =
                db.queryForList(
                        """
                        SELECT request_id AS requestId, issued_coupon_id AS issuedCouponId, order_id AS orderId,
                               order_amount AS orderAmount, state AS status, reason, discount_amount AS discountAmount,
                               order_amount-discount_amount AS finalAmount, accepted_at AS acceptedAt,
                               used_at AS usedAt
                        FROM use_request WHERE user_id=? AND request_id=?
                        """,
                        user,
                        requestId);
        return ApiResponse.ok(
                results.isEmpty()
                        ? Map.of("requestId", requestId, "status", "UNKNOWN")
                        : results.get(0));
    }
}
