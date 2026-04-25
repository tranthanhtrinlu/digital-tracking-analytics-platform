CREATE DATABASE IF NOT EXISTS etl_dw;
USE etl_dw;

CREATE TABLE IF NOT EXISTS fact_events_hourly_final (
    event_date DATE NOT NULL,
    event_hour INT NOT NULL,
    custom_track VARCHAR(100) NOT NULL,
    total_events INT,
    unique_users INT,
    total_bid DOUBLE,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (event_date, event_hour, custom_track)
);

CREATE TABLE IF NOT EXISTS fact_campaign_hourly (
    event_date DATE NOT NULL,
    event_hour INT NOT NULL,
    campaign_id VARCHAR(100) NOT NULL,
    custom_track VARCHAR(100) NOT NULL,
    total_events INT,
    unique_users INT,
    total_bid DOUBLE,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (event_date, event_hour, campaign_id, custom_track)
);

CREATE TABLE IF NOT EXISTS dq_check_results (
    id INT AUTO_INCREMENT PRIMARY KEY,
    check_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    check_name VARCHAR(255),
    status VARCHAR(50),
    total_records INT,
    failed_records INT,
    message TEXT
);

CREATE TABLE IF NOT EXISTS etl_run_log (
    id INT AUTO_INCREMENT PRIMARY KEY,
    run_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    pipeline_name VARCHAR(255),
    status VARCHAR(50),
    source_records INT,
    target_records INT,
    message TEXT
);