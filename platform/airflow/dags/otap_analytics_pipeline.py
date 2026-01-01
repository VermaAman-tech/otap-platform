"""
Apache Airflow DAG for OTAP Analytics Pipeline

Orchestrates:
- dbt transformations (bronze → silver → gold)
- Iceberg table maintenance (compaction, expiration)
- Data quality checks
- Metadata updates
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.providers.dbt.cloud.operators.dbt import DbtCloudRunJobOperator
from airflow.utils.dates import days_ago

# Default arguments
default_args = {
    'owner': 'otap',
    'depends_on_past': False,
    'email': ['alerts@otap.com'],
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'execution_timeout': timedelta(hours=2),
}

# DAG definition
dag = DAG(
    'otap_analytics_pipeline',
    default_args=default_args,
    description='OTAP daily analytics pipeline with dbt',
    schedule_interval='0 2 * * *',  # Run daily at 2 AM
    start_date=days_ago(1),
    catchup=False,
    max_active_runs=1,
    tags=['otap', 'analytics', 'dbt', 'production'],
)

# dbt deps - install dependencies
dbt_deps = BashOperator(
    task_id='dbt_deps',
    bash_command='cd /opt/airflow/dbt && dbt deps --profiles-dir .',
    dag=dag,
)

# dbt seed - load seed data
dbt_seed = BashOperator(
    task_id='dbt_seed',
    bash_command='cd /opt/airflow/dbt && dbt seed --profiles-dir . --target prod',
    dag=dag,
)

# dbt run - bronze layer
dbt_run_bronze = BashOperator(
    task_id='dbt_run_bronze',
    bash_command='cd /opt/airflow/dbt && dbt run --profiles-dir . --target prod --models tag:bronze',
    dag=dag,
)

# dbt run - silver layer
dbt_run_silver = BashOperator(
    task_id='dbt_run_silver',
    bash_command='cd /opt/airflow/dbt && dbt run --profiles-dir . --target prod --models tag:silver',
    dag=dag,
)

# dbt run - gold layer
dbt_run_gold = BashOperator(
    task_id='dbt_run_gold',
    bash_command='cd /opt/airflow/dbt && dbt run --profiles-dir . --target prod --models tag:gold',
    dag=dag,
)

# dbt test - data quality tests
dbt_test = BashOperator(
    task_id='dbt_test',
    bash_command='cd /opt/airflow/dbt && dbt test --profiles-dir . --target prod',
    dag=dag,
)

# dbt docs generate
dbt_docs_generate = BashOperator(
    task_id='dbt_docs_generate',
    bash_command='cd /opt/airflow/dbt && dbt docs generate --profiles-dir . --target prod',
    dag=dag,
)

# Iceberg table compaction
def compact_iceberg_tables():
    """Run Iceberg table compaction via Spark"""
    from pyspark.sql import SparkSession
    
    spark = SparkSession.builder \
        .appName("OTAP Iceberg Compaction") \
        .config("spark.sql.catalog.iceberg", "org.apache.iceberg.spark.SparkCatalog") \
        .config("spark.sql.catalog.iceberg.type", "hadoop") \
        .config("spark.sql.catalog.iceberg.warehouse", "s3a://bronze/warehouse") \
        .getOrCreate()
    
    # Compact bronze events table
    spark.sql("CALL iceberg.system.rewrite_data_files('iceberg.bronze.bronze_events')")
    
    # Expire old snapshots (keep 7 days)
    spark.sql("""
        CALL iceberg.system.expire_snapshots(
            table => 'iceberg.bronze.bronze_events',
            older_than => TIMESTAMP '{{ macros.ds_add(ds, -7) }}'
        )
    """)
    
    spark.stop()

iceberg_maintenance = PythonOperator(
    task_id='iceberg_maintenance',
    python_callable=compact_iceberg_tables,
    dag=dag,
)

# Data quality monitoring
def check_data_freshness():
    """Check if data is fresh enough"""
    from trino.dbapi import connect
    from datetime import datetime, timedelta
    
    conn = connect(
        host='trino',
        port=8080,
        user='airflow',
        catalog='iceberg',
        schema='silver'
    )
    cursor = conn.cursor()
    
    # Check latest event timestamp
    cursor.execute("""
        SELECT MAX(event_timestamp) as latest_event
        FROM silver.silver_events
    """)
    result = cursor.fetchone()
    latest_event = result[0]
    
    # Alert if data is more than 2 hours old
    if latest_event < datetime.now() - timedelta(hours=2):
        raise ValueError(f"Data is stale! Latest event: {latest_event}")
    
    cursor.close()
    conn.close()

data_freshness_check = PythonOperator(
    task_id='data_freshness_check',
    python_callable=check_data_freshness,
    dag=dag,
)

# Task dependencies
dbt_deps >> dbt_seed >> dbt_run_bronze
dbt_run_bronze >> dbt_run_silver >> dbt_run_gold
dbt_run_gold >> [dbt_test, dbt_docs_generate]
dbt_test >> data_freshness_check
dbt_run_gold >> iceberg_maintenance

# Parallel execution of maintenance tasks
