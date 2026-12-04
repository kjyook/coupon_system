package coupon;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.ServletRequestBindingException;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;

record ApiResponse(boolean success, Object data, String message) {
    static ApiResponse ok(Object data) {
        return new ApiResponse(true, data, null);
    }

    static ApiResponse error(String message) {
        return new ApiResponse(false, null, message);
    }
}

class ApiException extends RuntimeException {
    final int status;

    ApiException(int status, String message) {
        super(message);
        this.status = status;
    }
}

class CouponNotFoundException extends ApiException {
    CouponNotFoundException() {
        super(404, "쿠폰을 찾을 수 없습니다.");
    }
}

class CouponExhaustedException extends ApiException {
    CouponExhaustedException() {
        super(409, "쿠폰 재고가 소진되었습니다.");
    }
}

class DuplicateCouponIssueException extends ApiException {
    DuplicateCouponIssueException() {
        super(409, "이미 발급받은 쿠폰입니다.");
    }
}

class CouponNotAvailableException extends ApiException {
    CouponNotAvailableException() {
        super(400, "쿠폰 발급 기간이 아닙니다.");
    }
}

@RestControllerAdvice
class GlobalExceptionHandler {
    private static final Logger log = LoggerFactory.getLogger(GlobalExceptionHandler.class);

    @ExceptionHandler(ApiException.class)
    ResponseEntity<ApiResponse> api(ApiException e) {
        return ResponseEntity.status(e.status).body(ApiResponse.error(e.getMessage()));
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
