-- Database initialization script for ecommerce data warehouse
-- Creates schemas for Bronze, Silver, and Gold layers

-- Create schemas
CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;

-- Grant permissions
GRANT ALL PRIVILEGES ON SCHEMA bronze TO airflow;
GRANT ALL PRIVILEGES ON SCHEMA silver TO airflow;
GRANT ALL PRIVILEGES ON SCHEMA gold TO airflow;

-- Create extension for UUID generation
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

-- Create extension for JSON functions
CREATE EXTENSION IF NOT EXISTS "pgcrypto";

-- Set default search path
ALTER DATABASE ecommerce_dw SET search_path = bronze, silver, gold, public;

-- Comment on schemas
COMMENT ON SCHEMA bronze IS 'Raw data layer - ingested data in original format';
COMMENT ON SCHEMA silver IS 'Cleaned and deduplicated data layer';
COMMENT ON SCHEMA gold IS 'Business-ready star schema for analytics';