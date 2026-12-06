package coupon.controller;

import coupon.model.CouponNotFoundException;
import coupon.model.CouponRuleException;
import coupon.model.CouponStockNotReadyException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.ServletRequestBindingException;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;

@RestControllerAdvice
class GlobalExceptionHandler {
    private static final Logger log = LoggerFactory.getLogger(GlobalExceptionHandler.class);

    @ExceptionHandler(ApiException.class)
    ResponseEntity<ApiResponse> api(ApiException e) {
        return ResponseEntity.status(e.status()).body(ApiResponse.error(e.getMessage()));
    }

    @ExceptionHandler(CouponRuleException.class)
    ResponseEntity<ApiResponse> couponRule(CouponRuleException e) {
        int status = switch (e.reason()) {
            case DUPLICATE_ISSUE, EXHAUSTED -> 409;
            case OUTSIDE_ISSUE_PERIOD -> 400;
            case WALLET_FORBIDDEN -> 403;
            case ALLOCATION_NOT_DURABLE -> 503;
        };
        return ResponseEntity.status(status).body(ApiResponse.error(e.getMessage()));
    }

    @ExceptionHandler(CouponNotFoundException.class)
    ResponseEntity<ApiResponse> couponNotFound(CouponNotFoundException e) {
        return ResponseEntity.status(404).body(ApiResponse.error(e.getMessage()));
    }

    @ExceptionHandler(CouponStockNotReadyException.class)
    ResponseEntity<ApiResponse> stockNotReady(CouponStockNotReadyException e) {
        return ResponseEntity.status(503).body(ApiResponse.error(e.getMessage()));
    }

    @ExceptionHandler({
        ServletRequestBindingException.class,
        MethodArgumentTypeMismatchException.class,
        HttpMessageNotReadableException.class
    })
    ResponseEntity<ApiResponse> invalid(Exception e) {
        return ResponseEntity.badRequest().body(ApiResponse.error("요청 값이 올바르지 않습니다."));
    }

    @ExceptionHandler(Exception.class)
    ResponseEntity<ApiResponse> unavailable(Exception e) {
        log.warn("요청 처리 실패", e);
        return ResponseEntity.status(503).body(ApiResponse.error("일시적으로 처리할 수 없습니다."));
    }
}
