CREATE TABLE IF NOT EXISTS customers (
    id SERIAL PRIMARY KEY,
    name VARCHAR(100),
    email VARCHAR(100),
    age NUMERIC,
    gender VARCHAR(10),
    country VARCHAR(100),
    address VARCHAR(255),
    phone VARCHAR(25)
);

COPY customers(id, name, email, age, gender, country, address, phone)
FROM '/docker-entrypoint-initdb.d/crm.csv'
DELIMITER ','
CSV HEADER;


CREATE TABLE IF NOT EXISTS emg_sensor_data (
    user_id INTEGER NOT NULL,
    prosthesis_type VARCHAR(100) NOT NULL,
    muscle_group VARCHAR(100) NOT NULL,
    signal_frequency INTEGER,
    signal_duration INTEGER,
    signal_amplitude DECIMAL(5,2),
    signal_time DATE NOT NULL
);

COPY emg_sensor_data(user_id, prosthesis_type, muscle_group, signal_frequency, signal_duration, signal_amplitude, signal_time)
FROM '/docker-entrypoint-initdb.d/telemetry.csv'
DELIMITER ','
CSV HEADER;