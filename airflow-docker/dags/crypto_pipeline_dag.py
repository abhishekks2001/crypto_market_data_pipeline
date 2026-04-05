from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator
from datetime import datetime, timedelta


# CONFIG
default_args = {
    "owner": "abhishek",
    "depends_on_past": False,
    "start_date": datetime(2026, 3, 1),
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


# DAG
# -------------------
with DAG(
    dag_id="crypto_pipeline",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=["crypto", "data-engineering"],
) as dag:

    # Dynamic date from Airflow
    process_date = "{{ ds }}"

    
    # STEP 1 — PROCESSED LAYER
    
    run_processed = BashOperator(
        task_id="run_processed_layer",
        bash_command=f"python /opt/airflow/spark/processed_layer.py {process_date}"
    )

    
    # STEP 2 — CURATED LAYER
    
    run_curated = BashOperator(
        task_id="run_curated_layer",
        bash_command=f"python /opt/airflow/spark/curated_layer.py {process_date}"
    )


    
    # STEP 3 — REFRESH STAGE
    
    refresh_stage = SnowflakeOperator(
        task_id="refresh_stage",
        snowflake_conn_id="snowflake_default",
        sql="ALTER STAGE crypto_stage REFRESH;"
    )

    
    # STEP 4 — LOAD TABLES
    
    load_price_change = SnowflakeOperator(
        task_id="load_price_change",
        snowflake_conn_id="snowflake_default",
        sql="""
        COPY INTO CRYPTO_PRICE_CHANGE
        FROM @crypto_stage/price_change/
        PATTERN = '.*\\.parquet'
        FILE_FORMAT = (TYPE = PARQUET)
        MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;
        """
    )

    load_top_coins = SnowflakeOperator(
        task_id="load_top_coins",
        snowflake_conn_id="snowflake_default",
        sql="""
        COPY INTO CRYPTO_TOP_COINS
        FROM @crypto_stage/top_coins/
        PATTERN = '.*\\.parquet'
        FILE_FORMAT = (TYPE = PARQUET)
        MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;
        """
    )

    load_daily_trend = SnowflakeOperator(
        task_id="load_daily_trend",
        snowflake_conn_id="snowflake_default",
        sql="""
        COPY INTO DAILY_TREND
        FROM @crypto_stage/daily_trend/
        PATTERN = '.*\\.parquet'
        FILE_FORMAT = (TYPE = PARQUET)
        MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;
        """
    )

    load_volume_metrics = SnowflakeOperator(
        task_id="load_volume_metrics",
        snowflake_conn_id="snowflake_default",
        sql="""
        COPY INTO VOLUME_METRICS
        FROM @crypto_stage/volume_metrics/
        PATTERN ='.*\\.parquet'
        FILE_FORMAT = (TYPE = PARQUET)
        MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;
        """
    )

    
    # STEP 5 — VALIDATION
    
    validate_views = SnowflakeOperator(
        task_id="validate_views",
        snowflake_conn_id="snowflake_default",
        sql="""
        SELECT COUNT(*) FROM TOP_GAINERS;
        SELECT COUNT(*) FROM TOP_LOSERS;
        SELECT COUNT(*) FROM TOP_MARKET_COINS;
        """
    )

    
    # WORK FLOW
    run_processed >> run_curated >> refresh_stage >> [
        load_price_change,
        load_top_coins,
        load_daily_trend,
        load_volume_metrics
    ] >> validate_views