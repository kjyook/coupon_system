package coupon.controller;

import coupon.service.FailedJobService;
import coupon.service.FailedJobService.Outcome;
import org.springframework.context.annotation.Profile;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/** Local practice only: the header names the operator for the audit log and does not authenticate anyone. */
@RestController
@RequestMapping("/admin/coupons/failed")
@Profile("api")
class FailedJobController {
    private final FailedJobService failures;

    FailedJobController(FailedJobService failures) {
        this.failures = failures;
    }

    @GetMapping
    ApiResponse open(@RequestParam(value = "afterId", defaultValue = "0") long afterId,
                     @RequestParam(value = "limit", defaultValue = "50") int limit) {
        if (limit < 1 || limit > 100) throw new ApiException(400, "limit은 1~100이어야 합니다.");
        return ApiResponse.ok(failures.open(afterId, limit));
    }

    @PostMapping("/{id}/retry")
    ResponseEntity<ApiResponse> retry(@PathVariable("id") long id, @RequestHeader("X-Operator-Id") String operator,
                                      @RequestBody Decision body) {
        validate(operator, body);
        return respond(failures.retry(id, operator, body.reason()), id, "READY");
    }

    @PostMapping("/{id}/reject")
    ResponseEntity<ApiResponse> reject(@PathVariable("id") long id, @RequestHeader("X-Operator-Id") String operator,
                                       @RequestBody Decision body) {
        validate(operator, body);
        return respond(failures.reject(id, operator, body.reason()), id, "REJECTED");
    }

    private static void validate(String operator, Decision body) {
        if (!operator.matches("[a-zA-Z0-9._-]{1,64}")) throw new ApiException(400, "올바른 운영자 ID가 필요합니다.");
        if (body.reason() == null || body.reason().isBlank() || body.reason().length() > 500) {
            throw new ApiException(400, "500자 이내의 사유가 필요합니다.");
        }
    }

    private static ResponseEntity<ApiResponse> respond(Outcome outcome, long id, String state) {
        return switch (outcome) {
            case ACCEPTED -> ResponseEntity.status("READY".equals(state) ? 202 : 200)
                    .body(ApiResponse.ok(new Accepted(id, state)));
            case NOT_FOUND -> throw new ApiException(404, "실패 기록을 찾을 수 없습니다.");
            case CONFLICT -> throw new ApiException(409, "이미 처리 중이거나 이 작업을 할 수 없는 상태입니다.");
        };
    }

    private record Decision(String reason) {}

    private record Accepted(long id, String state) {}
}
