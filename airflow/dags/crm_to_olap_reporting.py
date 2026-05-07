from airflow import DAG
from airflow.operators.python import PythonOperator
from clickhouse_driver import Client
from datetime import datetime, timedelta, date
import psycopg2
import logging

logger = logging.getLogger(__name__)

POSTGRES_CONNECTION = {
    "host": "crm_db",
    "port": 5432,
    "dbname": "crm_db",
    "user": "crm_user",
    "password": "crm_password",
}

CLICKHOUSE_CONNECTION = {
    "host": "olap_db",
    "port": 9000,
    "user": "demo",
    "password": "demo",
    "secure": False,
}

def extract_crm_data(**context):

    conn = psycopg2.connect(**POSTGRES_CONNECTION)
    cursor = conn.cursor()

    execution_date = context['ds']

    query = '''
        SELECT
            id::text as user_id,
            name,
            email,
            age,
            gender,
            country,
            address,
            phone
        FROM customers
    '''

    cursor.execute(query, (execution_date, execution_date))
    rows = cursor.fetchall()
    cursor.close()
    conn.close()

    logger.info(f"Extracted {len(rows)} customers from DB")

    sanitized_rows: List[Tuple[int, str, str, float, str, str, str, str]] = []
    for row in rows:
        (
            customer_id,
            name,
            email,
            age,
            gender,
            country,
            address,
            phone,
        ) = row
        sanitized_rows.append(
            (
                int(customer_id),
                name or "",
                email or "",
                float(age) if age is not None else 0.0,
                gender or "unknown",
                country or "",
                address or "",
                phone or "",
            )
        )

    return sanitized_rows


def extract_telemetry_data(**context):

    conn = psycopg2.connect(**POSTGRES_CONNECTION)
    cursor = conn.cursor()

    execution_date = context['ds']

    query = '''
        SELECT
            user_id,
            prosthesis_type,
            muscle_group,
            signal_frequency,
            signal_duration,
            signal_amplitude,
            signal_time
        FROM emg_sensor_data
    '''

    cursor.execute(query, (execution_date, execution_date))
    rows = cursor.fetchall()
    cursor.close()
    conn.close()

    logger.info(f"Extracted {len(rows)} sensors data from DB")

    sanitized_rows: List[Tuple[int, str, str, int, int, float, datetime]] = []
    for row in rows:
        (
            user_id,
            prosthesis_type,
            muscle_group,
            signal_frequency,
            signal_duration,
            signal_amplitude,
            signal_time,
        ) = row

        if isinstance(signal_time, str):
            signal_time_dt = datetime.strptime(signal_time, '%Y-%m-%d %H:%M:%S')
        elif isinstance(signal_time, datetime):
            signal_time_dt = signal_time
        elif isinstance(signal_time, date):
            signal_time_dt = datetime.combine(signal_time, datetime.min.time())
        else:
            signal_time_dt = datetime.now()

        sanitized_rows.append(
            (
                int(user_id),
                prosthesis_type or "",
                muscle_group or "",
                int(signal_frequency),
                int(signal_duration),
                float(signal_amplitude),
                signal_time_dt,
            )
        )

    return sanitized_rows


def load_customers_to_olap(**context):

    ti = context['ti']
    customers = ti.xcom_pull(task_ids='extract_crm_data')    

    client = Client(**CLICKHOUSE_CONNECTION)
    client.execute(
        """
        CREATE TABLE IF NOT EXISTS crm_customers (
            id UInt32,
            name String,
            email String,
            age Float32,
            gender String,
            country String,
            address String,
            phone String
        )
        ENGINE = ReplacingMergeTree()
        ORDER BY id
        """
    )
    client.execute("TRUNCATE TABLE crm_customers")

    if customers:
        client.execute(
            "INSERT INTO crm_customers (id, name, email, age, gender, country, address, phone) VALUES",
            customers,
        )
    else:
        logger.info("No customers to load")
        return

    logger.info(f"Loaded {len(customers)} customers to olap (ClickHouse)")

def load_telemetry_to_olap(**context):

    ti = context['ti']
    sensors = ti.xcom_pull(task_ids='extract_telemetry_data')    

    client = Client(**CLICKHOUSE_CONNECTION)
    client.execute(
        """
        CREATE TABLE IF NOT EXISTS telemetry (
            user_id UInt32,
            prosthesis_type String,
            muscle_group String,
            signal_frequency UInt64,
            signal_duration UInt64,
            signal_amplitude Decimal(5,2),
            signal_time DateTime
        )
        ENGINE = ReplacingMergeTree()
        ORDER BY (user_id, prosthesis_type, signal_time)
        """
    )
    client.execute("TRUNCATE TABLE telemetry")

    if sensors:
        client.execute(
            "INSERT INTO telemetry (user_id, prosthesis_type, muscle_group, signal_frequency, signal_duration, signal_amplitude, signal_time) VALUES",
            sensors,
        )
    else:
        logger.info("No sensors data to load")
        return

    logger.info(f"Loaded {len(sensors)} sensors data to olap (ClickHouse)")

def create_reporting_table(**context):

    client = Client(**CLICKHOUSE_CONNECTION)
    client.execute(
        """
        CREATE TABLE IF NOT EXISTS reporting_customer_telemetry (
            user_id UInt32,
            name String,
            email String,
            country String,
            age Float32,
            gender String,
            signals_total UInt64,
            prosthesis_types UInt64,
            avg_signal_amplitude Nullable(Decimal(10,4)),
            avg_signal_duration Nullable(Float64),
            first_signal_time Nullable(DateTime),
            last_signal_time Nullable(DateTime)
        )
        ENGINE = MergeTree()
        ORDER BY user_id
        """
    ) 

def build_reporting_table(**context):

    client = Client(**CLICKHOUSE_CONNECTION)
    client.execute("TRUNCATE TABLE reporting_customer_telemetry")

    client.execute(
        """
        INSERT INTO reporting_customer_telemetry
        SELECT
            c.id AS user_id,
            c.name,
            c.email,
            c.country,
            c.age,
            c.gender,
            count(e.signal_time) AS signals_total,
            countDistinct(e.prosthesis_type) AS prosthesis_types,
            avgOrNull(e.signal_amplitude) AS avg_signal_amplitude,
            avgOrNull(e.signal_duration) AS avg_signal_duration,
            minOrNull(e.signal_time) AS first_signal_time,
            maxOrNull(e.signal_time) AS last_signal_time
        FROM crm_customers AS c
        LEFT JOIN telemetry AS e
        ON e.user_id = c.id
        GROUP BY
            c.id,
            c.name,
            c.email,
            c.country,
            c.age,
            c.gender
        """
    )

with DAG(
    "crm_to_olap_reporting",
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    },
    description='ETL CRM customers into ClickHouse and build telemetry reporting mart joined with customer profiles',
    schedule_interval="0 * * * *",
    catchup=False,
    start_date=datetime(2024, 1, 1),
    tags=["etl", "crm", "clickhouse", "reporting"]
) as dag:

    #Tasks
    extract_crm_task = PythonOperator(
        task_id='extract_crm_data',
        python_callable=extract_crm_data
    )

    extract_telemetry_task = PythonOperator(
        task_id='extract_telemetry_data',
        python_callable=extract_telemetry_data
    )

    load_customers_task = PythonOperator(
        task_id='load_customers_to_olap',
        python_callable=load_customers_to_olap
    )

    load_telemetry_task = PythonOperator(
        task_id='load_telemetry_to_olap',
        python_callable=load_telemetry_to_olap
    )

    create_reporting_table_task = PythonOperator(
        task_id='create_reporting_table',
        python_callable=create_reporting_table
    )

    build_reporting_table_task = PythonOperator(
        task_id='build_reporting_table',
        python_callable=build_reporting_table
    )

    extract_crm_task >> load_customers_task
    extract_telemetry_task >> load_telemetry_task
    create_reporting_table_task >> build_reporting_table_task
    [load_customers_task, load_telemetry_task] >> build_reporting_table_task