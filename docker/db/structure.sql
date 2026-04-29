CREATE TABLE IF NOT EXISTS processed_agent_data (
    id SERIAL PRIMARY KEY,
    device_id VARCHAR(100),
    type VARCHAR(50),
    location JSONB,
    payload JSONB,
    road_state VARCHAR(50),
    timestamp TIMESTAMP
);