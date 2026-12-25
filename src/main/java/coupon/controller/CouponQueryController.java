package coupon.controller;

import com.fasterxml.jackson.annotation.JsonInclude;
import coupon.model.Coupon;
import coupon.model.Events;
import org.springframework.http.CacheControl;
import org.springframework.http.ResponseEntity;
import coupon.service.CouponQueryService;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.context.annotation.Profile;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.LocalDateTime;

import static coupon.controller.ApiException.requirePositive;

@RestController
@RequestMapping("/api/coupons")
@Profile("api")
class CouponQueryController {
    private final CouponQueryService queries;

    CouponQueryController(CouponQueryService queries) {
        this.queries = queries;
    }

    @GetMapping("/available")
    ApiResponse available() {
        return ApiResponse.ok(queries.available().stream()
                .map(entry -> new AvailableResponse(CouponResponse.from(entry.coupon()), entry.remaining()))
                .toList());
    }

    @GetMapping("/{id}/stock")
    ApiResponse stock(@PathVariable("id") long couponId) {
        return ApiResponse.ok(new StockResponse(couponId, queries.remaining(couponId)));
    }

    @GetMapping("/{id}/issue-status")
    ApiResponse issueStatus(
            @PathVariable("id") long couponId, @RequestHeader("X-User-Id") long userId) {
        requirePositive(userId);
        var result = queries.issueStatus(couponId, userId);
        return ApiResponse.ok(new IssueStatusResponse(
                result.status(), result.issuedCouponId(), result.allocationId()));
    }

    @GetMapping("/{id}/issue-requests/{requestId}")
    ResponseEntity<ApiResponse> receipt(@PathVariable("id") long couponId, @PathVariable("requestId") String requestId,
                                        @RequestHeader("X-User-Id") long userId) {
        requirePositive(couponId);
        requirePositive(userId);
        if (!Events.validRequestId(requestId)) throw new ApiException(400, "올바른 접수 번호가 필요합니다.");
        return queries.receipt(new Events.Issue(couponId, userId, requestId))
                .map(result -> (result.undecided() ? ResponseEntity.accepted().header("Retry-After", "5")
                        : ResponseEntity.ok()).cacheControl(CacheControl.noStore())
                        .body(ApiResponse.ok(result)))
                .orElseGet(() -> ResponseEntity.accepted().header("Retry-After", "1")
                        .cacheControl(CacheControl.noStore())
                        .body(ApiResponse.ok(new PendingLookup(requestId, "UNCONFIRMED"))));
    }

    private record PendingLookup(String requestId, String status) {}

    @GetMapping("/users/{id}")
    ApiResponse wallet(@PathVariable("id") long ownerId, @RequestHeader("X-User-Id") long userId) {
        requirePositive(userId);
        return ApiResponse.ok(queries.wallet(ownerId, userId, false));
    }

    @GetMapping("/users/{id}/usable")
    ApiResponse usableWallet(@PathVariable("id") long ownerId, @RequestHeader("X-User-Id") long userId,
                             HttpServletRequest request) {
        requirePositive(userId);
        // The legacy endpoint applied the filter only to the literal /usable suffix.
        boolean usableOnly = request.getRequestURI().endsWith("/usable");
        return ApiResponse.ok(queries.wallet(ownerId, userId, usableOnly));
    }

    @GetMapping("/use-requests/{requestId}")
    ApiResponse useStatus(@PathVariable("requestId") String requestId,
                          @RequestHeader("X-User-Id") long userId) {
        requirePositive(userId);
        return queries.useStatus(userId, requestId).map(ApiResponse::ok)
                .orElseGet(() -> ApiResponse.ok(new UnknownUseResponse(requestId, "UNKNOWN")));
    }

    private record AvailableResponse(CouponResponse coupon, int remaining) {}

    private record CouponResponse(
            long id, String name, String description, String couponType, String status, int discountValue,
            Integer minOrderAmount, Integer maxDiscountAmount, int totalQuantity, int issuedQuantity,
            int validDays, LocalDateTime startDate, LocalDateTime endDate) {
        private static CouponResponse from(Coupon coupon) {
            return new CouponResponse(coupon.id, coupon.name, coupon.description, coupon.couponType, coupon.status,
                    coupon.discountValue, coupon.minOrderAmount, coupon.maxDiscountAmount, coupon.totalQuantity,
                    coupon.issuedQuantity, coupon.validDays, coupon.startDate, coupon.endDate);
        }
    }

    private record StockResponse(long couponId, int remaining) {}

    @JsonInclude(JsonInclude.Include.NON_NULL)
    private record IssueStatusResponse(
            String status, Long issuedCouponId, String allocationId) {}

    private record UnknownUseResponse(String requestId, String status) {}
}
