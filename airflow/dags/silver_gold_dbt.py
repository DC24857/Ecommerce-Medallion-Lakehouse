"""
Airflow DAG for Silver and Gold Layer Transformations using dbt
Runs dbt models to transform Bronze -> Silver -> Gold
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup
from airflow.providers.postgres.operators.postgres import PostgresOperator

default_args = {
    'owner': 'data-engineering',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'silver_gold_dbt_transform',
    default_args=default_args,
    description='Run dbt transformations for Silver and Gold layers',
    schedule_interval='@daily',
    catchup=False,
    max_active_runs=1,
    tags=['silver', 'gold', 'dbt', 'transform'],
) as dag:

    # Install dbt packages
    dbt_deps = BashOperator(
        task_id='dbt_deps',
        bash_command='cd /opt/airflow/dbt && dbt deps',
        env={
            'DBT_PROFILES_DIR': '/opt/airflow/dbt',
            'DBT_PROJECT_DIR': '/opt/airflow/dbt',
        }
    )

    # Debug dbt connection
    dbt_debug = BashOperator(
        task_id='dbt_debug',
        bash_command='cd /opt/airflow/dbt && dbt debug',
        env={
            'DBT_PROFILES_DIR': '/opt/airflow/dbt',
            'DBT_PROJECT_DIR': '/opt/airflow/dbt',
        }
    )

    # Run Silver layer models (staging + intermediate)
    with TaskGroup('silver_layer', tooltip='Silver Layer Transformations') as silver_layer:
        dbt_run_staging = BashOperator(
            task_id='dbt_run_staging',
            bash_command='cd /opt/airflow/dbt && dbt run --select tag:silver --models staging.*',
            env={
                'DBT_PROFILES_DIR': '/opt/airflow/dbt',
                'DBT_PROJECT_DIR': '/opt/airflow/dbt',
            }
        )

        dbt_run_intermediate = BashOperator(
            task_id='dbt_run_intermediate',
            bash_command='cd /opt/airflow/dbt && dbt run --select tag:silver --models intermediate.*',
            env={
                'DBT_PROFILES_DIR': '/opt/airflow/dbt',
                'DBT_PROJECT_DIR': '/opt/airflow/dbt',
            }
        )

        dbt_test_silver = BashOperator(
            task_id='dbt_test_silver',
            bash_command='cd /opt/airflow/dbt && dbt test --select tag:silver',
            env={
                'DBT_PROFILES_DIR': '/opt/airflow/dbt',
                'DBT_PROJECT_DIR': '/opt/airflow/dbt',
            }
        )

        dbt_run_staging >> dbt_run_intermediate >> dbt_test_silver

    # Run Gold layer models (dimensions + facts)
    with TaskGroup('gold_layer', tooltip='Gold Layer Transformations') as gold_layer:
        dbt_run_dimensions = BashOperator(
            task_id='dbt_run_dimensions',
            bash_command='cd /opt/airflow/dbt && dbt run --select tag:gold --models marts.dim_*',
            env={
                'DBT_PROFILES_DIR': '/opt/airflow/dbt',
                'DBT_PROJECT_DIR': '/opt/airflow/dbt',
            }
        )

        dbt_run_facts = BashOperator(
            task_id='dbt_run_facts',
            bash_command='cd /opt/airflow/dbt && dbt run --select tag:gold --models marts.fact_*',
            env={
                'DBT_PROFILES_DIR': '/opt/airflow/dbt',
                'DBT_PROJECT_DIR': '/opt/airflow/dbt',
            }
        )

        dbt_test_gold = BashOperator(
            task_id='dbt_test_gold',
            bash_command='cd /opt/airflow/dbt && dbt test --select tag:gold',
            env={
                'DBT_PROFILES_DIR': '/opt/airflow/dbt',
                'DBT_PROJECT_DIR': '/opt/airflow/dbt',
            }
        )

        dbt_run_dimensions >> dbt_run_facts >> dbt_test_gold

    # Generate dbt documentation
    dbt_docs_generate = BashOperator(
        task_id='dbt_docs_generate',
        bash_command='cd /opt/airflow/dbt && dbt docs generate',
        env={
            'DBT_PROFILES_DIR': '/opt/airflow/dbt',
            'DBT_PROJECT_DIR': '/opt/airflow/dbt',
        }
    )

    # Data quality summary
    gold_quality_summary = PostgresOperator(
        task_id='gold_quality_summary',
        postgres_conn_id='postgres_default',
        sql="""
            -- Summary of Gold layer data quality
            SELECT
                'dim_users' as table_name, COUNT(*) as row_count
            FROM gold.dim_users
            UNION ALL
            SELECT 'dim_products', COUNT(*) FROM gold.dim_products
            UNION ALL
            SELECT 'dim_date', COUNT(*) FROM gold.dim_date
            UNION ALL
            SELECT 'dim_warehouse', COUNT(*) FROM gold.dim_warehouse
            UNION ALL
            SELECT 'fact_orders', COUNT(*) FROM gold.fact_orders
            UNION ALL
            SELECT 'fact_order_items', COUNT(*) FROM gold.fact_order_items
            UNION ALL
            SELECT 'fact_inventory_daily', COUNT(*) FROM gold.fact_inventory_daily
            ORDER BY table_name;
        """,
    )

    # Task dependencies
    dbt_deps >> dbt_debug >> silver_layer >> gold_layer
    gold_layer >> [dbt_docs_generate, gold_quality_summary]