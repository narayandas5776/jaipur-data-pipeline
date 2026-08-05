-- ============================================
-- Jaipur Traffic Pipeline - Database Schema
-- Runs automatically on first PostgreSQL startup
-- ============================================

-- Location-level analytics (main dashboard)
CREATE TABLE IF NOT EXISTS live_traffic (
    id SERIAL PRIMARY KEY,
    location VARCHAR(100),
    current_avg_speed DOUBLE PRECISION,
    avg_vehicle_count DOUBLE PRECISION,
    processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Partition-level metrics (partition distribution dashboard)
CREATE TABLE IF NOT EXISTS partition_metrics (
    id SERIAL PRIMARY KEY,
    partition INT,
    location VARCHAR(100),
    message_count BIGINT,
    avg_speed DOUBLE PRECISION,
    avg_vehicle_count DOUBLE PRECISION,
    processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Indexes for faster queries
CREATE INDEX IF NOT EXISTS idx_live_traffic_location ON live_traffic(location);
CREATE INDEX IF NOT EXISTS idx_live_traffic_time ON live_traffic(processed_at);
CREATE INDEX IF NOT EXISTS idx_partition_metrics_partition ON partition_metrics(partition);
CREATE INDEX IF NOT EXISTS idx_partition_metrics_time ON partition_metrics(processed_at);