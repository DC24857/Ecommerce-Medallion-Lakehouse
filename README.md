<div align="center">

# 🏗️ E-commerce Medallion Lakehouse

Plataforma de datos con arquitectura Medallion (Bronze → Silver → Gold) para analítica de e-commerce.

![Python](https://img.shields.io/badge/Python-3776AB?style=flat&logo=python&logoColor=white) ![Airflow](https://img.shields.io/badge/Airflow-017CEB?style=flat&logo=apacheairflow&logoColor=white) ![dbt](https://img.shields.io/badge/dbt-FF694B?style=flat&logo=dbt&logoColor=white) ![PostgreSQL](https://img.shields.io/badge/PostgreSQL-336791?style=flat&logo=postgresql&logoColor=white) ![Docker](https://img.shields.io/badge/Docker-2496ED?style=flat&logo=docker&logoColor=white)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)
[![CI](https://img.shields.io/github/actions/workflow/status/DC24857/Ecommerce-Medallion-Lakehouse/ci.yml?label=CI&logo=githubactions&logoColor=white)](https://github.com/DC24857/Ecommerce-Medallion-Lakehouse/actions/workflows/ci.yml)

[![Portfolio](https://img.shields.io/badge/Portfolio-dc24857.github.io-16A34A?style=flat)](https://dc24857.github.io/)
[![LinkedIn](https://img.shields.io/badge/LinkedIn-0A66C2?style=flat&logo=linkedin&logoColor=white)](https://www.linkedin.com/in/david-c-273b7458/)

</div>

---

> 💼 **¿Tu negocio toma decisiones a ciegas porque sus datos están dispersos?** Diseño e implemento plataformas de datos como esta —ingestión, arquitectura Medallion (Bronze → Silver → Gold), transformaciones con dbt y calidad validada— para e-commerce y PyMEs. Pipeline completo desde **$15,000 MXN** · diagnóstico de tus datos desde **$3,000 MXN** · 📧 chadviper0@gmail.com · [Portafolio](https://dc24857.github.io/)

A modern data platform implementing the **Medallion Architecture** (Bronze → Silver → Gold) for e-commerce analytics, built with PostgreSQL, Apache Airflow, and dbt.

## 🏗️ Architecture Overview

```mermaid
flowchart TB
    subgraph EXT["📥 External Sources"]
        API[("E-commerce API\n(Orders, Users, Products)")]
        DB[("Operational DB\n(Inventory, Catalog)")]
        FILES[("Flat Files\n(CSV, JSON exports)")]
    end

    subgraph BRONZE["🥉 Bronze Layer\n(Raw Data Lake)"]
        B_USER[(bronze.users\nParquet/JSON)]
        B_PROD[(bronze.products\nParquet/JSON)]
        B_ORDER[(bronze.orders\nParquet/JSON)]
        B_ITEMS[(bronze.order_items\nParquet/JSON)]
        B_INV[(bronze.inventory\nParquet/JSON)]
    end

    subgraph SILVER["🥈 Silver Layer\n(Cleaned & Conformed)"]
        S_USER[stg_users\nView]
        S_PROD[stg_products\nView]
        S_ORDER[stg_orders\nView]
        S_ITEMS[stg_order_items\nView]
        S_INV[stg_inventory\nView]

        INT_ITEMS[int_order_items_enriched\nTable]
        INT_USER[int_user_order_summary\nTable]
    end

    subgraph GOLD["🥇 Gold Layer\n(Business-Ready Star Schema)"]
        DIM_USER[(dim_users)]
        DIM_PROD[(dim_products)]
        DIM_DATE[(dim_date)]
        DIM_WH[(dim_warehouse)]

        FACT_ORDER[(fact_orders)]
        FACT_ITEMS[(fact_order_items)]
        FACT_INV[(fact_inventory_daily)]
    end

    subgraph ORCH["⚙️ Orchestration & Quality"]
        AIRFLOW[Airflow DAGs]
        DBT[dbt Models & Tests]
        DOCS[dbt Docs]
    end

    subgraph CONSUMERS["📊 Consumers"]
        BI[BI Tools\n(Tableau, PowerBI, Metabase)]
        ML[ML Platform\n(Feature Store)]
        API_SVC[Data APIs\n(REST/GraphQL)]
        NOTEBOOK[Jupyter/Notebooks]
    end

    %% Data Flow
    API -->|Ingest| B_USER
    DB -->|Ingest| B_PROD
    DB -->|Ingest| B_INV
    FILES -->|Ingest| B_ORDER
    FILES -->|Ingest| B_ITEMS

    B_USER -->|Clean/Dedup| S_USER
    B_PROD -->|Clean/Dedup| S_PROD
    B_ORDER -->|Clean/Dedup| S_ORDER
    B_ITEMS -->|Clean/Dedup| S_ITEMS
    B_INV -->|Clean/Dedup| S_INV

    S_USER -->|Enrich| INT_USER
    S_ITEMS -->|Enrich| INT_ITEMS
    S_ORDER -->|Enrich| INT_ITEMS
    S_PROD -->|Enrich| INT_ITEMS

    S_USER -->|Build| DIM_USER
    S_PROD -->|Build| DIM_PROD
    INT_USER -->|Build| DIM_USER
    INT_ITEMS -->|Build| DIM_PROD
    S_INV -->|Build| DIM_WH

    %% Date dimension is generated
    DIM_DATE -.->|Generated| GOLD

    DIM_USER -->|Fact| FACT_ORDER
    DIM_DATE -->|Fact| FACT_ORDER
    DIM_USER -->|Fact| FACT_ITEMS
    DIM_PROD -->|Fact| FACT_ITEMS
    DIM_DATE -->|Fact| FACT_ITEMS
    DIM_WH -->|Fact| FACT_INV
    DIM_PROD -->|Fact| FACT_INV
    DIM_DATE -->|Fact| FACT_INV

    %% Orchestration
    AIRFLOW -.->|Schedule| BRONZE
    AIRFLOW -.->|Trigger| DBT
    DBT -.->|Transform| SILVER
    DBT -.->|Transform| GOLD
    DBT -.->|Test| SILVER
    DBT -.->|Test| GOLD
    DBT -.->|Document| DOCS

    %% Consumption
    GOLD -->|Query| BI
    GOLD -->|Features| ML
    GOLD -->|Serve| API_SVC
    GOLD -->|Explore| NOTEBOOK

    %% Styling
    classDef bronze fill:#cd7f32,stroke:#8b4513,stroke-width:2px,color:#fff
    classDef silver fill:#c0c0c0,stroke:#808080,stroke-width:2px,color:#000
    classDef gold fill:#ffd700,stroke:#b8860b,stroke-width:2px,color:#000
    classDef orch fill:#4a90d9,stroke:#2e5c8a,stroke-width:2px,color:#fff
    classDef consumer fill:#90ee90,stroke:#228b22,stroke-width:2px,color:#000
    classDef ext fill:#f0f0f0,stroke:#999,stroke-width:1px,stroke-dasharray: 5 5

    class B_USER,B_PROD,B_ORDER,B_ITEMS,B_INV bronze
    class S_USER,S_PROD,S_ORDER,S_ITEMS,S_INV,INT_ITEMS,INT_USER silver
    class DIM_USER,DIM_PROD,DIM_DATE,DIM_WH,FACT_ORDER,FACT_ITEMS,FACT_INV gold
    class AIRFLOW,DBT,DOCS orch
    class BI,ML,API_SVC,NOTEBOOK consumer
    class API,DB,FILES ext
```

## 📁 Project Structure

```
ecommerce-medallion-lakehouse/
├── docker-compose.yml          # Infrastructure: PostgreSQL + Airflow
├── requirements.txt            # Python dependencies
├── .env.example               # Environment variables template
├── scripts/
│   ├── init_db.sql            # Database initialization
│   └── generate_bronze_data.py # Synthetic data generator (Faker)
├── data/
│   ├── bronze/                # Raw Parquet/JSON files
│   ├── silver/                # Intermediate outputs (optional)
│   └── gold/                  # Final outputs (optional)
├── dbt/
│   ├── dbt_project.yml        # dbt project configuration
│   ├── profiles.yml           # Database connection profiles
│   ├── packages.yml           # dbt package dependencies
│   ├── models/
│   │   ├── staging/           # Silver layer: cleaning & dedup
│   │   ├── intermediate/      # Silver layer: enrichment
│   │   └── marts/             # Gold layer: dimensions & facts
│   ├── tests/                 # Custom data tests
│   └── macros/                # Reusable SQL macros
├── airflow/
│   ├── dags/
│   │   ├── bronze_data_generation.py    # Bronze ingestion DAG
│   │   ├── silver_gold_dbt.py           # Silver/Gold transform DAG
│   │   └── master_pipeline.py           # Master orchestration DAG
│   ├── logs/                  # Airflow logs
│   ├── plugins/               # Custom Airflow plugins
│   └── config/                # Airflow configuration
└── docs/                      # Documentation assets
```

## 🏷️ Medallion Layers Explained

### 🥉 Bronze Layer (Raw)
- **Purpose**: Immutable raw data landing zone
- **Format**: Parquet + JSON Lines
- **Characteristics**:
  - Schema-on-read
  - No transformations applied
  - Preserves original data fidelity
  - Compact single-file Parquet per table for portable loads
- **Tables**: `users`, `products`, `orders`, `order_items`, `inventory`

### 🥈 Silver Layer (Cleaned)
- **Purpose**: Cleaned, deduplicated, conformed data
- **Materialization**: Views (staging) + Tables (intermediate)
- **Transformations**:
  - Data type normalization
  - Null handling & defaults
  - Deduplication (latest record wins)
  - Standardized enums/codes
  - Derived attributes (cohorts, tiers, health scores)
- **Models**: `stg_*`, `int_*`

### 🥇 Gold Layer (Business-Ready)
- **Purpose**: Star schema optimized for analytics
- **Materialization**: Tables (partitioned & clustered)
- **Models**:
  - **Dimensions**: `dim_users`, `dim_products`, `dim_date`, `dim_warehouse`
  - **Facts**: `fact_orders`, `fact_order_items`, `fact_inventory_daily`
- **Features**:
  - Surrogate keys
  - Pre-aggregated metrics
  - SCD Type 1 for dimensions
  - Partitioned by date for performance

## 🚀 Quick Start

### Prerequisites
- Docker & Docker Compose v2+
- 8GB+ RAM recommended
- Ports 5432, 8080 available

### 1. Clone & Configure
```bash
git clone <repo-url>
cd ecommerce-medallion-lakehouse
cp .env.example .env
# Edit .env with your values (especially AIRFLOW_WEBSERVER_SECRET_KEY)
```

### 2. Start Infrastructure
```bash
docker compose up -d
```

### 3. Verify Services
```bash
# Check PostgreSQL
docker compose exec postgres pg_isready -U airflow -d ecommerce_dw

# Check Airflow (wait ~2 min for init)
open http://localhost:8080
# Default login: admin / admin (change in production!)
```

### 4. Generate Bronze Data
```bash
# Option A: Via Airflow UI (trigger bronze_data_generation DAG)
# Option B: Direct execution
docker compose exec airflow-webserver python /opt/airflow/scripts/generate_bronze_data.py
```

### 5. Run dbt Transformations
```bash
# Install dependencies
docker compose exec dbt dbt deps

# Run Silver layer
docker compose exec dbt dbt run --select tag:silver
docker compose exec dbt dbt test --select tag:silver

# Run Gold layer
docker compose exec dbt dbt run --select tag:gold
docker compose exec dbt dbt test --select tag:gold

# Generate docs
docker compose exec dbt dbt docs generate
```

### 6. Access Results
```bash
# Query Gold layer directly
docker compose exec postgres psql -U airflow -d ecommerce_dw -c "
  SELECT * FROM gold.fact_order_items LIMIT 10;
"
```

## 📊 Data Models

### Dimensions

| Model | Grain | Key Metrics |
|-------|-------|-------------|
| `dim_users` | 1 row per user | Lifetime value, order count, segments, status |
| `dim_products` | 1 row per product | Revenue, units sold, margin, inventory health |
| `dim_date` | 1 row per day | Fiscal periods, holidays, weekend flags |
| `dim_warehouse` | 1 row per warehouse | Stock levels, availability %, stockout rates |

### Facts

| Model | Grain | Measures |
|-------|-------|----------|
| `fact_orders` | 1 row per order | Subtotal, tax, shipping, total, status |
| `fact_order_items` | 1 row per line item | Quantity, revenue, cost, profit, margin % |
| `fact_inventory_daily` | 1 row per product/warehouse/day | On hand, available, reserved, stockout flags |

## 🔍 Data Quality

### Automated Tests (schema.yml)
- **Primary Key**: Not null + unique
- **Foreign Keys**: Referential integrity
- **Domain Values**: Accepted enums (status, tiers, etc.)
- **Range Checks**: Prices ≥ 0, quantities > 0, margins -100% to 100%
- **Format Validation**: Email regex, date ranges
- **Freshness**: Data loaded within 24h
- **Volume**: Minimum row counts

### Run Tests
```bash
# All tests
dbt test

# Specific layer
dbt test --select tag:silver
dbt test --select tag:gold

# With dbt-expectations (advanced)
dbt test --select test_type:expectations
```

## 🔄 Orchestration

### DAGs

| DAG | Schedule | Purpose |
|-----|----------|---------|
| `bronze_data_generation` | Daily | Generate/load synthetic Bronze data |
| `silver_gold_dbt_transform` | Daily | Run dbt models for Silver→Gold |
| `master_medallion_pipeline` | Daily 02:00 UTC | Full pipeline orchestration |

### Monitoring
- **Airflow UI**: http://localhost:8080
- **Task Duration**: Track SLAs
- **Data Freshness**: `dbt source freshness`
- **Test Results**: dbt artifacts in `target/`

## 🛠️ Development

### Local Development
```bash
# Install deps
pip install -r requirements.txt

# Set env
export DBT_PROFILES_DIR=$(pwd)/dbt
export DBT_PROJECT_DIR=$(pwd)/dbt

# Run dbt locally
dbt debug
dbt run
dbt test
dbt docs serve
```

### Adding New Models
1. Create SQL in appropriate folder (`models/staging/`, `models/marts/`)
2. Add to `schema.yml` with tests
3. Run `dbt run --select <model_name>`
4. Run `dbt test --select <model_name>`

### Custom Macros
Located in `dbt/macros/` - reusable SQL snippets for:
- Data quality tests
- Referential integrity checks
- Freshness validation

## 📈 Example Queries

### Top Products by Revenue
```sql
SELECT
  p.product_name,
  p.category,
  p.brand,
  SUM(f.revenue) as total_revenue,
  SUM(f.quantity) as units_sold,
  AVG(f.gross_margin_pct) as avg_margin_pct
FROM gold.fact_order_items f
JOIN gold.dim_products p ON f.product_key = p.product_id
JOIN gold.dim_date d ON f.order_date_key = d.date_key
WHERE d.date_actual >= CURRENT_DATE - INTERVAL '90 days'
GROUP BY 1,2,3
ORDER BY total_revenue DESC
LIMIT 20;
```

### Customer Cohort Analysis
```sql
SELECT
  u.cohort_month,
  d.date_trunc('month', d.date_actual) as activity_month,
  COUNT(DISTINCT u.user_id) as active_users,
  SUM(f.revenue) as cohort_revenue
FROM gold.fact_order_items f
JOIN gold.dim_users u ON f.user_key = u.user_id
JOIN gold.dim_date d ON f.order_date_key = d.date_key
WHERE u.cohort_month >= '2024-01-01'
GROUP BY 1,2
ORDER BY 1,2;
```

### Inventory Health Dashboard
```sql
SELECT
  w.warehouse_name,
  w.region,
  COUNT(DISTINCT i.product_key) as products_tracked,
  SUM(i.quantity_available) as total_available,
  SUM(i.units_to_reorder) as total_reorder_needed,
  COUNT(*) FILTER (WHERE i.is_stockout = 1) as stockout_count,
  ROUND(100.0 * COUNT(*) FILTER (WHERE i.is_stockout = 1) / COUNT(*), 1) as stockout_rate_pct
FROM gold.fact_inventory_daily i
JOIN gold.dim_warehouse w ON i.warehouse_key = w.warehouse_id
JOIN gold.dim_date d ON i.snapshot_date_key = d.date_key
WHERE d.date_actual = CURRENT_DATE
GROUP BY 1,2
ORDER BY stockout_rate_pct DESC;
```

## 🔧 Configuration

### Environment Variables
| Variable | Description | Default |
|----------|-------------|---------|
| `AIRFLOW_WEBSERVER_SECRET_KEY` | Flask secret for sessions | Required |
| `POSTGRES_HOST` | Database host | `postgres` |
| `POSTGRES_DB` | Database name | `ecommerce_dw` |
| `BRONZE_DATA_PATH` | Bronze data directory | `/opt/airflow/data/bronze` |
| `NUM_USERS` | Synthetic users to generate | `1000` |

### dbt Variables (dbt_project.yml)
```yaml
vars:
  bronze_schema: bronze
  silver_schema: silver
  gold_schema: gold
  start_date: '2023-01-01'
  end_date: '2025-12-31'
```

## 🧪 Testing Strategy

### Unit Tests (dbt)
- Schema tests in `schema.yml`
- Custom generic tests in `macros/data_quality.sql`
- dbt-expectations for statistical assertions

### Integration Tests
```bash
# Full pipeline test
docker compose run --rm airflow-webserver python -m pytest tests/ -v
```

### Data Contracts
- Source freshness checks
- Column-level lineage via dbt docs
- Breaking change detection in CI

## 📦 Deployment

### Production Considerations
1. **Secrets**: Use Airflow Connections / Variables, not `.env`
2. **Scaling**: Switch to CeleryExecutor + Redis for Airflow
3. **Storage**: Move Bronze to S3/GCS + use external tables
4. **Compute**: Use dbt Cloud or dedicated dbt runner
5. **Monitoring**: Add Datadog/Prometheus + alerting
6. **CI/CD**: GitHub Actions for dbt slim CI + Airflow DAG validation

### Kubernetes (Helm)
```bash
# Example: Deploy with Astronomer or official Helm charts
helm repo add apache-airflow https://airflow.apache.org
helm install airflow apache-airflow/airflow -f values.yaml
```

## 🤝 Contributing

1. Fork the repository
2. Create feature branch (`git checkout -b feature/amazing-feature`)
3. Make changes with tests
4. Run `dbt test` and `pre-commit run --all-files`
5. Submit PR with description

## 📄 License

MIT License - see LICENSE file for details.

## 🙏 Acknowledgments

- [Medallion Architecture](https://www.databricks.com/glossary/medallion-architecture) by Databricks
- [dbt](https://www.getdbt.com/) for transformation framework
- [Apache Airflow](https://airflow.apache.org/) for orchestration
- [Faker](https://faker.readthedocs.io/) for synthetic data generation
---

<div align="center">

<sub>Parte de mi portafolio · [Ver portafolio](https://dc24857.github.io/) · [LinkedIn](https://www.linkedin.com/in/david-c-273b7458/)</sub>

</div>
