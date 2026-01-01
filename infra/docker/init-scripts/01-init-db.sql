-- Initialize FleetDB schema

-- Enable logical replication for Debezium CDC
ALTER SYSTEM SET wal_level = 'logical';

-- Create schemas
CREATE SCHEMA IF NOT EXISTS fleet;

-- Devices table (operational data)
CREATE TABLE fleet.devices (
    device_id VARCHAR(50) PRIMARY KEY,
    device_type VARCHAR(20) NOT NULL,
    manufacturer VARCHAR(100),
    model VARCHAR(100),
    firmware_version VARCHAR(20),
    registration_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    last_seen TIMESTAMP,
    status VARCHAR(20) DEFAULT 'active',
    latitude DOUBLE PRECISION,
    longitude DOUBLE PRECISION,
    metadata JSONB,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Users/Operators table
CREATE TABLE fleet.operators (
    operator_id SERIAL PRIMARY KEY,
    username VARCHAR(100) UNIQUE NOT NULL,
    email VARCHAR(255) UNIQUE NOT NULL,
    full_name VARCHAR(255),
    role VARCHAR(50),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Device assignments
CREATE TABLE fleet.device_assignments (
    assignment_id SERIAL PRIMARY KEY,
    device_id VARCHAR(50) REFERENCES fleet.devices(device_id),
    operator_id INTEGER REFERENCES fleet.operators(operator_id),
    assigned_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    released_at TIMESTAMP,
    status VARCHAR(20) DEFAULT 'active'
);

-- Alerts configuration
CREATE TABLE fleet.alert_rules (
    rule_id SERIAL PRIMARY KEY,
    rule_name VARCHAR(100) NOT NULL,
    device_type VARCHAR(20),
    condition JSONB NOT NULL,
    severity VARCHAR(20),
    enabled BOOLEAN DEFAULT true,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Indexes for performance
CREATE INDEX idx_devices_status ON fleet.devices(status);
CREATE INDEX idx_devices_type ON fleet.devices(device_type);
CREATE INDEX idx_devices_last_seen ON fleet.devices(last_seen);
CREATE INDEX idx_device_assignments_device ON fleet.device_assignments(device_id);
CREATE INDEX idx_device_assignments_operator ON fleet.device_assignments(operator_id);

-- Trigger for updated_at
CREATE OR REPLACE FUNCTION update_updated_at_column()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = CURRENT_TIMESTAMP;
    RETURN NEW;
END;
$$ language 'plpgsql';

CREATE TRIGGER update_devices_updated_at BEFORE UPDATE ON fleet.devices
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

CREATE TRIGGER update_operators_updated_at BEFORE UPDATE ON fleet.operators
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

-- Insert sample data
INSERT INTO fleet.devices (device_id, device_type, manufacturer, model, firmware_version, status, latitude, longitude, metadata) VALUES
    ('DEV-001', 'vehicle', 'Tesla', 'Model 3', '2023.44.1', 'active', 37.7749, -122.4194, '{"color": "red", "year": 2023}'),
    ('DEV-002', 'vehicle', 'Rivian', 'R1T', '2023.35.0', 'active', 40.7128, -74.0060, '{"color": "blue", "year": 2023}'),
    ('DEV-003', 'sensor', 'Bosch', 'BME680', '1.2.3', 'active', 34.0522, -118.2437, '{"type": "environmental"}'),
    ('DEV-004', 'gateway', 'Cisco', 'IR1101', '17.6.3', 'active', 41.8781, -87.6298, '{"connectivity": "5G"}'),
    ('DEV-005', 'vehicle', 'Ford', 'F-150 Lightning', '2023.40.0', 'maintenance', 29.7604, -95.3698, '{"color": "white", "year": 2024}');

INSERT INTO fleet.operators (username, email, full_name, role) VALUES
    ('john.doe', 'john.doe@otap.com', 'John Doe', 'fleet_manager'),
    ('jane.smith', 'jane.smith@otap.com', 'Jane Smith', 'operator'),
    ('bob.wilson', 'bob.wilson@otap.com', 'Bob Wilson', 'technician');

INSERT INTO fleet.device_assignments (device_id, operator_id, status) VALUES
    ('DEV-001', 1, 'active'),
    ('DEV-002', 2, 'active'),
    ('DEV-005', 3, 'active');

INSERT INTO fleet.alert_rules (rule_name, device_type, condition, severity, enabled) VALUES
    ('High Temperature', 'sensor', '{"metric": "temperature", "operator": ">", "threshold": 50}', 'warning', true),
    ('Low Battery', 'vehicle', '{"metric": "battery_level", "operator": "<", "threshold": 20}', 'critical', true),
    ('Offline Device', 'all', '{"metric": "last_seen", "operator": ">", "threshold": 300}', 'warning', true);

-- Create publication for Debezium
CREATE PUBLICATION dbz_publication FOR ALL TABLES;

-- Grant permissions
GRANT ALL PRIVILEGES ON SCHEMA fleet TO otap;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA fleet TO otap;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA fleet TO otap;
