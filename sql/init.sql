CREATE DATABASE IF NOT EXISTS pid2b_dw;
USE pid2b_dw;

-- 1. MASTER DATA & DIMENSI MESIN
CREATE TABLE IF NOT EXISTS dim_machine (
    machine_id VARCHAR(20) PRIMARY KEY,
    machine_name VARCHAR(100) NOT NULL,
    pump_type VARCHAR(50) NOT NULL,
    rated_flow_m3h DECIMAL(10,2) NOT NULL,
    rated_head_m DECIMAL(10,2) NOT NULL,
    install_date DATE NOT NULL,
    next_service_date DATE NOT NULL
);

INSERT IGNORE INTO dim_machine VALUES
('PUMP-01', 'Pompa Distribusi Utama 1', 'Centrifugal Multistage', 160.00, 45.00, '2024-01-15', '2026-12-15'),
('PUMP-02', 'Pompa Distribusi Utama 2', 'Centrifugal Multistage', 168.00, 45.00, '2024-01-15', '2026-12-15'),
('PUMP-03', 'Pompa Booster Utara',     'Centrifugal End-Suction', 176.00, 40.00, '2024-03-10', '2027-01-10'),
('PUMP-04', 'Pompa Booster Selatan',   'Centrifugal End-Suction', 184.00, 40.00, '2024-03-10', '2027-01-10'),
('PUMP-05', 'Pompa Cadangan / Peak',   'Vertical Turbine',        192.00, 50.00, '2024-06-01', '2027-02-01');

-- 2. DIMENSI SENSOR (20 PERANGKAT)
CREATE TABLE IF NOT EXISTS dim_sensor (
    device_id VARCHAR(30) PRIMARY KEY,
    machine_id VARCHAR(20) NOT NULL,
    device_type VARCHAR(30) NOT NULL,
    unit VARCHAR(20) NOT NULL,
    min_valid DECIMAL(10,2) NOT NULL,
    max_valid DECIMAL(10,2) NOT NULL,
    FOREIGN KEY (machine_id) REFERENCES dim_machine(machine_id)
);

INSERT IGNORE INTO dim_sensor VALUES
('PUMP-01-PS', 'PUMP-01', 'pressure_suction', 'bar', 0.00, 5.00),
('PUMP-01-PD', 'PUMP-01', 'pressure_discharge', 'bar', 0.00, 10.00),
('PUMP-01-FLOW', 'PUMP-01', 'flowmeter', 'm3/h', 0.00, 300.00),
('PUMP-01-MOTOR', 'PUMP-01', 'motor', 'A / C', 0.00, 120.00),
('PUMP-02-PS', 'PUMP-02', 'pressure_suction', 'bar', 0.00, 5.00),
('PUMP-02-PD', 'PUMP-02', 'pressure_discharge', 'bar', 0.00, 10.00),
('PUMP-02-FLOW', 'PUMP-02', 'flowmeter', 'm3/h', 0.00, 300.00),
('PUMP-02-MOTOR', 'PUMP-02', 'motor', 'A / C', 0.00, 120.00),
('PUMP-03-PS', 'PUMP-03', 'pressure_suction', 'bar', 0.00, 5.00),
('PUMP-03-PD', 'PUMP-03', 'pressure_discharge', 'bar', 0.00, 10.00),
('PUMP-03-FLOW', 'PUMP-03', 'flowmeter', 'm3/h', 0.00, 300.00),
('PUMP-03-MOTOR', 'PUMP-03', 'motor', 'A / C', 0.00, 120.00),
('PUMP-04-PS', 'PUMP-04', 'pressure_suction', 'bar', 0.00, 5.00),
('PUMP-04-PD', 'PUMP-04', 'pressure_discharge', 'bar', 0.00, 10.00),
('PUMP-04-FLOW', 'PUMP-04', 'flowmeter', 'm3/h', 0.00, 300.00),
('PUMP-04-MOTOR', 'PUMP-04', 'motor', 'A / C', 0.00, 120.00),
('PUMP-05-PS', 'PUMP-05', 'pressure_suction', 'bar', 0.00, 5.00),
('PUMP-05-PD', 'PUMP-05', 'pressure_discharge', 'bar', 0.00, 10.00),
('PUMP-05-FLOW', 'PUMP-05', 'flowmeter', 'm3/h', 0.00, 300.00),
('PUMP-05-MOTOR', 'PUMP-05', 'motor', 'A / C', 0.00, 120.00);

-- 3. MASTER THRESHOLD DETEKSI ANOMALI
CREATE TABLE IF NOT EXISTS master_thresholds (
    rule_name VARCHAR(50) PRIMARY KEY,
    cavitation_suction_max_bar DECIMAL(6,2) NOT NULL,
    cavitation_flow_std_min DECIMAL(6,2) NOT NULL,
    dry_run_flow_max_m3h DECIMAL(6,2) NOT NULL,
    dry_run_current_max_a DECIMAL(6,2) NOT NULL
);

INSERT IGNORE INTO master_thresholds VALUES
('default_pump_rules', 0.50, 30.00, 1.00, 15.00);

-- 4. DIMENSI WAKTU & JENIS KEGAGALAN (STAR SCHEMA)
CREATE TABLE IF NOT EXISTS dim_time (
    time_key INT PRIMARY KEY,
    full_datetime DATETIME NOT NULL,
    date_val DATE NOT NULL,
    hour_val INT NOT NULL,
    day_name VARCHAR(15) NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_failure_type (
    failure_code VARCHAR(30) PRIMARY KEY,
    failure_name VARCHAR(100) NOT NULL,
    severity VARCHAR(20) NOT NULL,
    recommended_action TEXT NOT NULL
);

INSERT IGNORE INTO dim_failure_type VALUES
('DRY_RUN', 'Dry-Run (Pompa Berjalan Tanpa Air)', 'CRITICAL', 'Matikan pompa segera, periksa level reservoir & katup hisap.'),
('CAVITATION', 'Kavitasi (Tekanan Hisap Rendah & Fluktuasi Debit)', 'WARNING', 'Turunkan beban pompa, periksa saringan hisap tersumbat.'),
('UNPLANNED_DOWN', 'Unplanned Downtime (Trip / Kerusakan Mendadak)', 'CRITICAL', 'Inspeksi panel motor, overload relay, dan bearing pompa.');

-- 5. TABEL STREAMING REAL-TIME (OUTPUT SPARK)
CREATE TABLE IF NOT EXISTS stream_window_metrics (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    window_type VARCHAR(10) NOT NULL,
    window_start DATETIME NOT NULL,
    window_end DATETIME NOT NULL,
    machine_id VARCHAR(20) NOT NULL,
    avg_current_a DECIMAL(10,2),
    max_current_a DECIMAL(10,2),
    avg_flow_m3h DECIMAL(10,2),
    std_flow_m3h DECIMAL(10,2),
    min_suction_bar DECIMAL(10,2),
    station_total_flow_m3h DECIMAL(10,2),
    is_dry_run TINYINT(1) DEFAULT 0,
    is_cavitation TINYINT(1) DEFAULT 0,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE KEY uq_win (window_type, window_start, machine_id)
);

CREATE TABLE IF NOT EXISTS fact_alert (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    alert_time DATETIME NOT NULL,
    machine_id VARCHAR(20) NOT NULL,
    failure_code VARCHAR(30) NOT NULL,
    window_type VARCHAR(10) NOT NULL,
    detail TEXT,
    UNIQUE KEY uq_alert (alert_time, machine_id, failure_code, window_type)
);

-- 6. TABEL FAKTA BATCH WAREHOUSE & AUDIT DATA QUALITY (OUTPUT AIRFLOW/PANDAS)
CREATE TABLE IF NOT EXISTS fact_machine_hourly (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    time_key INT NOT NULL,
    machine_id VARCHAR(20) NOT NULL,
    avg_flow_m3h DECIMAL(10,2),
    avg_current_a DECIMAL(10,2),
    avg_suction_bar DECIMAL(10,2),
    avg_discharge_bar DECIMAL(10,2),
    run_seconds INT DEFAULT 0,
    unplanned_down_seconds INT DEFAULT 0,
    availability_pct DECIMAL(6,2) DEFAULT 100.00,
    UNIQUE KEY uq_hourly (time_key, machine_id)
);

CREATE TABLE IF NOT EXISTS fact_downtime_event (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    start_time DATETIME NOT NULL,
    end_time DATETIME NOT NULL,
    machine_id VARCHAR(20) NOT NULL,
    failure_code VARCHAR(30) NOT NULL,
    duration_seconds INT NOT NULL
);

CREATE TABLE IF NOT EXISTS dq_audit_log (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    batch_run_time DATETIME NOT NULL,
    total_raw_records INT NOT NULL,
    duplicate_dropped INT DEFAULT 0,
    missing_fixed INT DEFAULT 0,
    out_of_range_fixed INT DEFAULT 0,
    inconsistent_format_fixed INT DEFAULT 0,
    stuck_sensor_flagged INT DEFAULT 0,
    duplicate_injected INT DEFAULT NULL,
    missing_injected INT DEFAULT NULL,
    out_of_range_injected INT DEFAULT NULL,
    inconsistent_format_injected INT DEFAULT NULL,
    stuck_sensor_injected INT DEFAULT NULL,
    stuck_episodes_detected INT DEFAULT NULL
);