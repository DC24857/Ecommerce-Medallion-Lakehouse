"""
Master Pipeline DAG - Orchestrates the full Medallion Lakehouse pipeline
Bronze -> Silver -> Gold with proper dependencies
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup
from airflow.sensors.external_task import ExternalTaskSensor

default_args = {
    'owner': 'data-engineering',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=10),
}

with DAG(
    'master_medallion_pipeline',
    default_args=default_args,
    description='Master orchestration for E-commerce Medallion Lakehouse',
    schedule_interval='0 2 * * *',  # Daily at 2 AM UTC
    catchup=False,
    max_active_runs=1,
    tags=['master', 'orchestration', 'medallion', 'ecommerce'],
) as dag:

    # Trigger Bronze data generation
    trigger_bronze = TriggerDagRunOperator(
        task_id='trigger_bronze_generation',
        trigger_dag_id='bronze_data_generation',
        wait_for_completion=True,
        poke_interval=60,
        trigger_run_id=None,
        conf={'run_type': 'scheduled'},
    )

    # Wait for Bronze to complete (redundant with wait_for_completion but explicit)
    wait_bronze = ExternalTaskSensor(
        task_id='wait_bronze_complete',
        external_dag_id='bronze_data_generation',
        external_task_id='bronze_quality_checks',
        mode='reschedule',
        timeout=3600,
        poke_interval=60,
    )

    # Trigger Silver/Gold dbt transformations
    trigger_silver_gold = TriggerDagRunOperator(
        task_id='trigger_silver_gold_transform',
        trigger_dag_id='silver_gold_dbt_transform',
        wait_for_completion=True,
        poke_interval=60,
        conf={'run_type': 'scheduled'},
    )

    # Post-pipeline validation
    def validate_pipeline_completion(**context):
        """Validate that all layers have fresh data"""
        import psycopg2

        conn = psycopg2.connect(
            host='postgres',
            database='ecommerce_dw',
            user='airflow',
            password='airflow'
        )
        cur = conn.cursor()

        checks = [
            ("Bronze Users", "SELECT COUNT(*) FROM bronze.users WHERE created_at >= CURRENT_DATE - INTERVAL '1 day'"),
            ("Silver Staging Users", "SELECT COUNT(*) FROM silver.stg_users WHERE dbt_loaded_at >= CURRENT_DATE - INTERVAL '1 day'"),
            ("Gold Dim Users", "SELECT COUNT(*) FROM gold.dim_users WHERE dbt_updated_at >= CURRENT_DATE - INTERVAL '1 day'"),
            ("Gold Fact Order Items", "SELECT COUNT(*) FROM gold.fact_order_items WHERE dbt_updated_at >= CURRENT_DATE - INTERVAL '1 day'"),
        ]

        results = []
        for name, query in checks:
            cur.execute(query)
            count = cur.fetchone()[0]
            results.append(f"{name}: {count:,} records")
            if count == 0:
                raise ValueError(f"Validation failed: {name} has 0 new records")

        cur.close()
        conn.close()

        print("Pipeline validation passed:")
        for r in results:
            print(f"  - {r}")

        return results

    validate_completion = PythonOperator(
        task_id='validate_pipeline_completion',
        python_callable=validate_pipeline_completion,
        provide_context=True,
    )

    # Send notification (placeholder for Slack/Email integration)
    notify_completion = PythonOperator(
        task_id='notify_completion',
        python_callable=lambda: print("✅ Medallion Lakehouse pipeline completed successfully!"),
    )

    # Task dependencies
    trigger_bronze >> wait_bronze >> trigger_silver_gold >> validate_completion >> notify_completion