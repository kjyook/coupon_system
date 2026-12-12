package coupon.controller;

import coupon.model.Events;
import coupon.service.CouponCommandService;
import org.springframework.context.annotation.Profile;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.net.URI;
import java.util.UUID;

import static coupon.controller.ApiException.requirePositive;

@RestController
@RequestMapping("/api/coupons")
@Profile("api")
class CouponCommandController {
    private final CouponCommandService commands;

    CouponCommandController(CouponCommandService commands) {
        this.commands = commands;
    }

    @PostMapping("/{id}/issue")
    ResponseEntity<ApiResponse> issue(
            @PathVariable("id") long couponId, @RequestHeader("X-User-Id") long userId,
            @RequestHeader(value = "Idempotency-Key", required = false) String clientId,
            @RequestParam(value = "newOnly", defaultValue = "false") boolean newOnly) {
        requirePositive(couponId);
        requirePositive(userId);
        String requestId = clientId == null ? UUID.randomUUID().toString() : clientId;
        if (!Events.validRequestId(requestId)) throw new ApiException(400, "올바른 접수 번호가 필요합니다.");
        var result = commands.requestIssue(new Events.Issue(couponId, userId, requestId), clientId != null && !newOnly);
        URI location = URI.create("/api/coupons/" + couponId + "/issue-requests/" + requestId);
        return ResponseEntity.status("PROCESSING".equals(result.status()) ? 202 : 200)
                .location(location).body(ApiResponse.ok(result));
    }

    @PostMapping("/{id}/use")
    ResponseEntity<ApiResponse> use(
            @PathVariable("id") long issuedCouponId,
            @RequestHeader("X-User-Id") long userId,
            @RequestBody UseInput body) {
        requirePositive(userId);
        requirePositive(issuedCouponId);
        requirePositive(body.orderId());
        requirePositive(body.orderAmount());
        if (!Events.validRequestId(body.requestId())) {
            throw new ApiException(400, "올바른 요청 번호가 필요합니다.");
        }
        commands.requestUse(new Events.Use(userId, issuedCouponId, body.requestId(), body.orderId(), body.orderAmount()));
        return ResponseEntity.accepted()
                .body(ApiResponse.ok(new UseAccepted(body.requestId(), "PROCESSING")));
    }

    private record UseInput(String requestId, long orderId, long orderAmount) {}

    private record UseAccepted(String requestId, String status) {}
}
