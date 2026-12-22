"""
Airflow DAG for Bronze Layer Data Generation
Generates synthetic e-commerce data using Faker and stores as Parquet/JSON
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.utils.task_group import TaskGroup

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
    'bronze_data_generation',
    default_args=default_args,
    description='Generate synthetic e-commerce data for Bronze layer',
    schedule_interval='@daily',
    catchup=False,
    max_active_runs=1,
    tags=['bronze', 'data-generation', 'ecommerce'],
) as dag:

    # Create bronze schema if not exists
    create_bronze_schema = PostgresOperator(
        task_id='create_bronze_schema',
        postgres_conn_id='postgres_default',
        sql="""
            CREATE SCHEMA IF NOT EXISTS bronze;
            GRANT ALL ON SCHEMA bronze TO airflow;
        """,
    )

    # Generate bronze data using Python script
    generate_bronze_data = BashOperator(
        task_id='generate_bronze_data',
        bash_command='''
            cd /opt/airflow && \
            python scripts/generate_bronze_data.py
        ''',
        env={
            'PYTHONPATH': '/opt/airflow:/opt/airflow/dags'
        }
    )

    # Validate generated data
    validate_bronze_data = BashOperator(
        task_id='validate_bronze_data',
        bash_command='''
            cd /opt/airflow && \
            python -c "
            import pyarrow.parquet as pq
            import os

            bronze_path = '/opt/airflow/data/bronze'
            for root, dirs, files in os.walk(bronze_path):
                for f in files:
                    if f.endswith('.parquet'):
                        path = os.path.join(root, f)
                        pf = pq.ParquetFile(path)
                        print(f'{path}: {pf.metadata.num_rows} rows, {pf.metadata.num_columns} cols')
            print('Validation complete!')
            "
        ''',
    )

    # Create external tables in PostgreSQL for Bronze data
    create_external_tables = PostgresOperator(
        task_id='create_external_tables',
        postgres_conn_id='postgres_default',
        sql="""
            -- Create foreign tables pointing to Parquet files
            -- Note: Requires postgres_fdw or similar extension for production
            -- For demo, we'll create regular tables and use COPY

            CREATE TABLE IF NOT EXISTS bronze.users (
                user_id UUID PRIMARY KEY,
                email VARCHAR(255),
                first_name VARCHAR(100),
                last_name VARCHAR(100),
                phone VARCHAR(50),
                date_of_birth DATE,
                gender CHAR(1),
                address JSONB,
                created_at TIMESTAMP,
                updated_at TIMESTAMP,
                is_active BOOLEAN,
                loyalty_tier VARCHAR(20),
                marketing_opt_in BOOLEAN,
                source VARCHAR(50)
            );

            CREATE TABLE IF NOT EXISTS bronze.products (
                product_id UUID PRIMARY KEY,
                sku VARCHAR(50),
                name VARCHAR(255),
                description TEXT,
                category VARCHAR(100),
                subcategory VARCHAR(100),
                brand VARCHAR(100),
                price NUMERIC(12,2),
                cost NUMERIC(12,2),
                weight_kg NUMERIC(8,3),
                dimensions_cm JSONB,
                color VARCHAR(50),
                size VARCHAR(20),
                tags TEXT[],
                is_active BOOLEAN,
                created_at TIMESTAMP,
                updated_at TIMESTAMP
            );

            CREATE TABLE IF NOT EXISTS bronze.orders (
                order_id UUID PRIMARY KEY,
                user_id UUID,
                order_date TIMESTAMP,
                status VARCHAR(20),
                payment_method VARCHAR(30),
                payment_status VARCHAR(20),
                subtotal NUMERIC(12,2),
                tax NUMERIC(12,2),
                shipping NUMERIC(12,2),
                total NUMERIC(12,2),
                currency CHAR(3),
                shipping_address JSONB,
                billing_address JSONB,
                notes TEXT,
                created_at TIMESTAMP,
                updated_at TIMESTAMP
            );

            CREATE TABLE IF NOT EXISTS bronze.order_items (
                order_item_id UUID PRIMARY KEY,
                order_id UUID,
                product_id UUID,
                quantity INT,
                unit_price NUMERIC(12,2),
                discount NUMERIC(12,2),
                line_total NUMERIC(12,2)
            );

            CREATE TABLE IF NOT EXISTS bronze.inventory (
                inventory_id UUID PRIMARY KEY,
                product_id UUID,
                warehouse_id VARCHAR(20),
                warehouse_name VARCHAR(100),
                quantity_on_hand INT,
                quantity_reserved INT,
                quantity_available INT,
                reorder_point INT,
                reorder_quantity INT,
                last_restocked TIMESTAMP,
                last_counted TIMESTAMP,
                bin_location VARCHAR(50),
                status VARCHAR(20),
                created_at TIMESTAMP,
                updated_at TIMESTAMP
            );

            -- Grant permissions
            GRANT SELECT ON ALL TABLES IN SCHEMA bronze TO airflow;
        """,
    )

    # Load data into PostgreSQL (using COPY for demo)
    load_bronze_to_postgres = BashOperator(
        task_id='load_bronze_to_postgres',
        bash_command='''
            cd /opt/airflow && \
            python -c "
            import pandas as pd
            import pyarrow.parquet as pq
            import psycopg2
            import os

            conn = psycopg2.connect(
                host='postgres',
                database='ecommerce_dw',
                user='airflow',
                password='airflow'
            )
            cur = conn.cursor()

            bronze_path = '/opt/airflow/data/bronze'
            tables = ['users', 'products', 'orders', 'order_items', 'inventory']

            for table in tables:
                parquet_path = os.path.join(bronze_path, table, f'{table}.parquet')
                if os.path.exists(parquet_path):
                    # Read parquet
                    df = pd.read_parquet(parquet_path)
                    print(f'Loading {len(df)} rows to bronze.{table}...')

                    # Convert to CSV in memory and COPY
                    import io
                    output = io.StringIO()
                    df.to_csv(output, sep='\\t', header=False, index=False, na_rep='\\\\N')
                    output.seek(0)

                    cur.copy_from(output, f'bronze.{table}', sep='\\t', null='\\\\N')
                    conn.commit()
                    print(f'Loaded bronze.{table}')

            cur.close()
            conn.close()
            print('All bronze tables loaded!')
            "
        ''',
    )

    # Data quality checks on bronze layer
    bronze_quality_checks = PostgresOperator(
        task_id='bronze_quality_checks',
        postgres_conn_id='postgres_default',
        sql="""
            -- Check for null primary keys
            DO $$
            DECLARE
                r RECORD;
                null_count INT;
            BEGIN
                FOR r IN SELECT 'users' as tbl, 'user_id' as pk UNION ALL
                         SELECT 'products', 'product_id' UNION ALL
                         SELECT 'orders', 'order_id' UNION ALL
                         SELECT 'order_items', 'order_item_id' UNION ALL
                         SELECT 'inventory', 'inventory_id'
                LOOP
                    EXECUTE format('SELECT COUNT(*) FROM bronze.%I WHERE %I IS NULL', r.tbl, r.pk) INTO null_count;
                    IF null_count > 0 THEN
                        RAISE EXCEPTION 'Null primary keys found in bronze.%: %', r.tbl, null_count;
                    END IF;
                END LOOP;
                RAISE NOTICE 'All bronze primary key checks passed';
            END $$;
        """,
    )

    # Task dependencies
    create_bronze_schema >> generate_bronze_data >> validate_bronze_data
    validate_bronze_data >> create_external_tables >> load_bronze_to_postgres
    load_bronze_to_postgres >> bronze_quality_checks