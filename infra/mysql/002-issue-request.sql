CREATE TABLE IF NOT EXISTS issue_request (
    coupon_id BIGINT NOT NULL,
    user_id BIGINT NOT NULL,
    request_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    state ENUM('ISSUED','DUPLICATE','CLOSED','NOT_OPEN','NOT_FOUND') NOT NULL,
    issued_coupon_id BIGINT,
    source_partition INT NOT NULL,
    source_offset BIGINT NOT NULL,
    accepted_at DATETIME(3) NOT NULL,
    PRIMARY KEY (coupon_id, user_id, request_id)
);
