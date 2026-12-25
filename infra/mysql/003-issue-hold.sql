-- 발급 + 보류 + 미발급 종료 + 잔여 = 총수량. 앞의 셋은 다시 신규 신청에 열리지 않는 자리다.
ALTER TABLE coupon
    ADD COLUMN held_quantity INT NOT NULL DEFAULT 0,
    ADD COLUMN forfeited_quantity INT NOT NULL DEFAULT 0,
    ADD CONSTRAINT coupon_seats CHECK (held_quantity >= 0 AND forfeited_quantity >= 0
        AND issued_quantity + held_quantity + forfeited_quantity <= total_quantity);

ALTER TABLE issue_request
    MODIFY state ENUM('ISSUED','DUPLICATE','CLOSED','NOT_OPEN','NOT_FOUND','HELD','REJECTED') NOT NULL;

-- READY: 운영자가 재처리를 요청해 워커가 가져갈 작업. holds_seat: 쿠폰 한 장을 보류한 발급 실패.
ALTER TABLE recovery_job
    MODIFY state ENUM('WAITING','MANUAL','DONE','READY','REJECTED') NOT NULL DEFAULT 'WAITING',
    ADD COLUMN holds_seat BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN updated_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3);

CREATE TABLE admin_audit_log (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    recovery_job_id BIGINT NOT NULL,
    operator_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    action ENUM('RETRY','REJECT') NOT NULL,
    reason VARCHAR(500) NOT NULL,
    created_at DATETIME(3) NOT NULL,
    INDEX job_history (recovery_job_id, id),
    FOREIGN KEY (recovery_job_id) REFERENCES recovery_job(id)
);
