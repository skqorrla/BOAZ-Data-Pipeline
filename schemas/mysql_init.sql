USE pipeline_db;

-- 이벤트 원본 정형화 테이블
CREATE TABLE IF NOT EXISTS events (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    event_id VARCHAR(36) NOT NULL,
    timestamp DATETIME NOT NULL,
    user_id VARCHAR(50) NOT NULL,
    session_id VARCHAR(50) NOT NULL,
    event_type VARCHAR(30) NOT NULL,
    page_url VARCHAR(255) NOT NULL,
    device VARCHAR(20) NOT NULL,
    browser VARCHAR(30) NOT NULL,
    ip_address VARCHAR(45) NOT NULL,
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_timestamp (timestamp),
    INDEX idx_user_id (user_id),
    INDEX idx_event_type (event_type)
);

-- 일별 사용자 통계 테이블
CREATE TABLE IF NOT EXISTS daily_user_stats (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    stat_date DATE NOT NULL,
    user_id VARCHAR(50) NOT NULL,
    page_views INT DEFAULT 0,
    clicks INT DEFAULT 0,
    purchases INT DEFAULT 0,
    total_spent DECIMAL(12, 2) DEFAULT 0.00,
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    UNIQUE KEY uk_date_user (stat_date, user_id),
    INDEX idx_stat_date (stat_date)
);

-- 시간별 페이지 통계 테이블
CREATE TABLE IF NOT EXISTS hourly_page_stats (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    stat_datetime DATETIME NOT NULL,
    page_url VARCHAR(255) NOT NULL,
    view_count INT DEFAULT 0,
    unique_users INT DEFAULT 0,
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    UNIQUE KEY uk_datetime_page (stat_datetime, page_url),
    INDEX idx_stat_datetime (stat_datetime)
);

-- 배치 처리 상태 추적 테이블
CREATE TABLE IF NOT EXISTS batch_status (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    batch_id VARCHAR(36) NOT NULL,
    start_time DATETIME NOT NULL,
    end_time DATETIME,
    records_processed INT DEFAULT 0,
    status VARCHAR(20) DEFAULT 'running',
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_batch_id (batch_id)
);

