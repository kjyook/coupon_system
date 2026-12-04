SET NAMES utf8mb4;

CREATE TABLE coupon (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    name VARCHAR(120) NOT NULL,
    description VARCHAR(500) NOT NULL DEFAULT '',
    coupon_type ENUM('FIXED_AMOUNT','PERCENTAGE') NOT NULL,
    status ENUM('ACTIVE','INACTIVE','EXHAUSTED','EXPIRED') NOT NULL DEFAULT 'ACTIVE',
    discount_value INT NOT NULL,
    min_order_amount INT,
    max_discount_amount INT,
    total_quantity INT NOT NULL,
    issued_quantity INT NOT NULL DEFAULT 0,
    valid_days INT NOT NULL,
    start_date DATETIME(3) NOT NULL,
    end_date DATETIME(3) NOT NULL,
    stock_prepared BOOLEAN NOT NULL DEFAULT FALSE,
    stock_published BOOLEAN NOT NULL DEFAULT FALSE,
    CHECK (total_quantity >= 0 AND issued_quantity BETWEEN 0 AND total_quantity),
    CHECK (valid_days > 0 AND start_date < end_date AND discount_value >= 0),
    CHECK (coupon_type <> 'PERCENTAGE' OR discount_value <= 100),
    CHECK (min_order_amount IS NULL OR min_order_amount >= 0),
    CHECK (max_discount_amount IS NULL OR max_discount_amount >= 0)
);
CREATE TABLE issued_coupon (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    coupon_id BIGINT NOT NULL,
    user_id BIGINT NOT NULL,
    allocation_id CHAR(36) NOT NULL UNIQUE,
    status ENUM('ISSUED','USED','EXPIRED','CANCELLED') NOT NULL,
    issued_at DATETIME(3) NOT NULL,
    expired_at DATETIME(3) NOT NULL,
    used_at DATETIME(3),
    UNIQUE (coupon_id,user_id),
    INDEX wallet (user_id,id),
    FOREIGN KEY (coupon_id) REFERENCES coupon(id)
);
CREATE TABLE coupon_usage_history (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    issued_coupon_id BIGINT NOT NULL UNIQUE,
    user_id BIGINT NOT NULL,
    order_id BIGINT NOT NULL,
    order_amount BIGINT NOT NULL,
    discount_amount BIGINT NOT NULL,
    used_at DATETIME(3) NOT NULL,
    FOREIGN KEY (issued_coupon_id) REFERENCES issued_coupon(id)
);
CREATE TABLE use_request (
    user_id BIGINT NOT NULL,
    request_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    issued_coupon_id BIGINT NOT NULL,
    order_id BIGINT NOT NULL,
    order_amount BIGINT NOT NULL,
    accepted_at DATETIME(3) NOT NULL,
    source_partition INT NOT NULL,
    source_offset BIGINT NOT NULL,
    used_at DATETIME(3),
    state ENUM('PROCESSING','USED','REJECTED') NOT NULL DEFAULT 'PROCESSING',
    reason VARCHAR(80),
    discount_amount BIGINT,
    PRIMARY KEY(user_id, request_id)
);
CREATE TABLE processed_record (
    topic VARCHAR(64) NOT NULL,
    partition_id INT NOT NULL,
    record_offset BIGINT NOT NULL,
    PRIMARY KEY (topic, partition_id, record_offset)
);
CREATE TABLE kafka_cleanup_progress (
    topic VARCHAR(64) NOT NULL,
    partition_id INT NOT NULL,
    confirmed_before BIGINT NOT NULL,
    PRIMARY KEY (topic,partition_id)
);
CREATE TABLE recovery_job (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    topic VARCHAR(64) NOT NULL,
    partition_id INT NOT NULL,
    record_offset BIGINT NOT NULL,
    event_key VARCHAR(160),
    payload MEDIUMTEXT,
    accepted_ms BIGINT NOT NULL,
    last_error VARCHAR(700) NOT NULL,
    attempts INT NOT NULL DEFAULT 0,
    state ENUM('WAITING','MANUAL','DONE') NOT NULL DEFAULT 'WAITING',
    next_attempt DATETIME(3) NOT NULL,
    UNIQUE(topic,partition_id,record_offset),
    INDEX due_jobs(state,next_attempt)
);
INSERT INTO coupon(name,description,coupon_type,discount_value,max_discount_amount,total_quantity,valid_days,start_date,end_date)
VALUES ('첫 방문 20% 할인', '100명 한정', 'PERCENTAGE',20,5000,100,7,UTC_TIMESTAMP(3) - INTERVAL 1 HOUR, UTC_TIMESTAMP(3) + INTERVAL 30 DAY);
