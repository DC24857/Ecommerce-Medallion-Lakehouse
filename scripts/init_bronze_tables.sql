-- Bronze layer table definitions (empty tables, ready for COPY/INSERT)
--
-- Extracted from airflow/dags/bronze_data_generation.py (create_external_tables)
-- so the same DDL can be applied by CI and local setups without running Airflow.
-- Column order matches the generators' output; loaders should insert with
-- explicit column names (see scripts/load_bronze_to_postgres.py).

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