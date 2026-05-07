CREATE TABLE IF NOT EXISTS crm_customers (
    id UInt32,
    name String,
    email String,
    age Float32,
    gender String,
    country String,
    address String,
    phone String
) ENGINE = MergeTree()
ORDER BY id;

CREATE TABLE IF NOT EXISTS telemetry (
    user_id UInt32,
    prosthesis_type String,
    muscle_group String,
    signal_frequency UInt32,
    signal_duration UInt32,
    signal_amplitude Decimal(5,2),
    signal_time DateTime
) ENGINE = MergeTree()
ORDER BY (user_id, prosthesis_type, signal_time);