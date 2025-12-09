# ❄️ dbt + Snowflake + Airflow Data Pipeline

A modern data engineering project demonstrating a complete ELT pipeline using **dbt** for data transformations, **Snowflake** as the cloud data warehouse, and **Apache Airflow** for orchestration.

![Snowflake Datawarehouse](./Viz/Snowflake%20Datawarehouse.png)

---

## Table of Contents

1. [Project Overview](#project-overview)
2. [Snowflake RBAC Setup](#1-snowflake-rbac-setup)
3. [dbt Project Configuration](#2-dbt-project-configuration)
4. [Staging and Source Models](#3-staging-and-source-models)
5. [Fact Tables and Data Marts](#4-fact-tables-and-data-marts)
6. [dbt Macros](#5-dbt-macros)
7. [Generic and Singular Tests](#6-generic-and-singular-tests)
8. [Orchestration with Airflow](#7-orchestration-with-airflow)

---

## 1. Project Overview

This project implements a data pipeline that:
- Extracts data from Snowflake's TPC-H sample dataset
- Transforms it through staging, intermediate, and mart layers
- Uses dbt for modular SQL transformations and testing
- Orchestrates everything with Apache Airflow using Cosmos

---

## 2. Snowflake RBAC Setup

The first step involves setting up Role-Based Access Control (RBAC) in Snowflake. This includes creating:

### Warehouse
```sql
CREATE WAREHOUSE dbt_wh 
    WITH WAREHOUSE_SIZE = 'X-SMALL'
    AUTO_SUSPEND = 300
    AUTO_RESUME = TRUE;
```

### Database and Schema
```sql
CREATE DATABASE dbt_db;
CREATE SCHEMA dbt_db.dbt_schema;
```

### Roles and Users
```sql
-- Create a dedicated role for dbt
CREATE ROLE dbt_role;

-- Grant necessary privileges
GRANT USAGE ON WAREHOUSE dbt_wh TO ROLE dbt_role;
GRANT ALL ON DATABASE dbt_db TO ROLE dbt_role;
GRANT ALL ON SCHEMA dbt_db.dbt_schema TO ROLE dbt_role;

-- Create a service user for dbt/Airflow
CREATE USER dbt_user
    PASSWORD = '***'
    DEFAULT_ROLE = dbt_role
    DEFAULT_WAREHOUSE = dbt_wh;

GRANT ROLE dbt_role TO USER dbt_user;
```

![Datawarehouse creation on Snowflake](./Viz/Datawarehouse%20creation%20on%20Snowflake.png)

---

## 3. dbt Project Configuration

The `dbt_project.yml` file defines the project structure and model configurations:

```yaml
name: 'data_pipeline'
version: '1.1.1'
profile: 'data_pipeline'

model-paths: ["models"]
analysis-paths: ["analyses"]
test-paths: ["tests"]
seed-paths: ["seeds"]
macro-paths: ["macros"]
snapshot-paths: ["snapshots"]

models:
  data_pipeline:
    staging:
      +materialized: view
      snowflake_warehouse: dbt_wh
    marts:
      +materialized: table
      snowflake_warehouse: dbt_wh
```

**Key configurations:**
- **Staging models** are materialized as `views` for quick iteration
- **Marts models** are materialized as `tables` for better query performance
- Both use the `dbt_wh` warehouse for execution

---

## 4. Staging and Source Models

### Source Definition

Sources are defined in `tpch_sources.yml`, pointing to Snowflake's sample TPC-H data:

```yaml
sources:
  - name: tpch
    database: snowflake_sample_data
    schema: tpch_sf1
    tables:
      - name: orders
        columns:
          - name: o_orderkey
            tests:
              - unique
              - not_null
      - name: lineitem
        columns:
          - name: l_orderkey
            tests:
              - relationships:
                  to: source('tpch','orders')
                  field: o_orderkey
```

### Staging Models

Staging models clean and rename source columns to follow consistent naming conventions:

**`stg_tpch_orders.sql`**
```sql
select 
    o_orderkey as order_key,
    o_custkey as customer_key,
    o_orderstatus as status_code,
    o_totalprice as total_price,
    o_orderdate as order_date
from 
    {{ source('tpch', 'orders') }}
```

**`stg_tpch_line_items.sql`**
```sql
select
    {{ dbt_utils.generate_surrogate_key(['l_orderkey', 'l_linenumber']) }} as order_item_key,
    l_orderkey as order_key,
    l_partkey as part_key,
    l_linenumber as line_number,
    l_quantity as quantity,
    l_extendedprice as extended_price,
    l_discount as discount_percentage,
    l_tax as tax_rate
from
    {{ source('tpch', 'lineitem') }}
```

---

## 5. Fact Tables and Data Marts

### Data Flow Architecture

```
Sources (TPC-H)
     │
     ▼
┌─────────────────────────────────────┐
│  Staging Layer (Views)              │
│  • stg_tpch_orders                  │
│  • stg_tpch_line_items              │
└─────────────────────────────────────┘
     │
     ▼
┌─────────────────────────────────────┐
│  Intermediate Layer                 │
│  • int_orders_items                 │
│  • int_order_items_summary          │
└─────────────────────────────────────┘
     │
     ▼
┌─────────────────────────────────────┐
│  Marts Layer (Tables)               │
│  • fct_orders                       │
└─────────────────────────────────────┘
```

### Intermediate Models

**`int_orders_items.sql`** - Joins orders with line items and calculates discounts:
```sql
select 
    line_item.order_item_key,
    line_item.part_key,
    line_item.line_number,
    line_item.extended_price,
    orders.order_key,
    orders.customer_key,
    orders.order_date,
    {{ discounted_amount('line_item.extended_price', 'line_item.discount_percentage') }} as item_discount_amount
from
    {{ ref('stg_tpch_orders') }} as orders
join 
    {{ ref('stg_tpch_line_items') }} as line_item
    on orders.order_key = line_item.order_key
order by orders.order_date
```

**`int_order_items_summary.sql`** - Aggregates line items by order:
```sql
select 
    order_key,
    sum(extended_price) as gross_item_sales_amount,
    sum(item_discount_amount) as item_discount_amount
from
    {{ ref('int_orders_items') }}
group by order_key
```

### Fact Table

**`fct_orders.sql`** - Final orders fact table:
```sql
select
    orders.*,
    order_item_summary.gross_item_sales_amount,
    order_item_summary.item_discount_amount
from
    {{ ref('stg_tpch_orders') }} as orders
join
    {{ ref('int_order_items_summary') }} as order_item_summary
    on orders.order_key = order_item_summary.order_key
order by order_date
```

---

## 6. dbt Macros

Custom macros encapsulate reusable business logic. The `discounted_amount` macro calculates discount amounts:

**`macros/pricing.sql`**
```sql
{% macro discounted_amount(extended_price, discount_percentage, scale=2) %}
    (-1 * {{ extended_price }} * {{ discount_percentage }})::decimal(16, {{ scale }})
{% endmacro %}
```

**Usage:**
```sql
{{ discounted_amount('line_item.extended_price', 'line_item.discount_percentage') }}
```

This macro:
- Takes price and discount percentage as inputs
- Returns a properly scaled decimal value
- Can be reused across multiple models

---

## 7. Generic and Singular Tests

### Generic Tests

Generic tests are defined in YAML files and apply built-in or custom test logic:

**`generic_tests.yml`**
```yaml
models:
  - name: fct_orders
    columns:
      - name: order_key
        tests:
          - unique
          - not_null
          - relationships:
              to: ref('stg_tpch_orders')
              field: order_key
              severity: warn
      - name: status_code
        tests:
          - accepted_values:
              values: ['P', 'O', 'F']
```

### Singular Tests

Singular tests are custom SQL queries that validate specific business rules:

**`tests/fct_orders_date_valid.sql`** - Ensures order dates are within valid range:
```sql
select *
from {{ ref('fct_orders') }}
where
    date(order_date) > CURRENT_DATE()
    or date(order_date) < date('1990-01-01')
```

**`tests/fct_orders_discount.sql`** - Validates discount values are not positive:
```sql
select *
from {{ ref('fct_orders') }}
where item_discount_amount > 0
```

> 💡 Tests pass when they return **zero rows**. Any rows returned indicate a failure.

---

## 8. Orchestration with Airflow

The pipeline is orchestrated using **Apache Airflow** with **Cosmos** (Astronomer's dbt integration).

### Docker Setup

The `Dockerfile` creates a virtual environment for dbt:

```dockerfile
FROM quay.io/astronomer/astro-runtime:10.3.0

RUN python -m venv dbt_venv && source dbt_venv/bin/activate && \
    pip install --no-cache-dir dbt-snowflake && deactivate
```

![Airflow container in Docker](./Viz/Airflow%20container%20dans%20Docker.png)

### DAG Definition

**`dags/dbt_dag.py`**
```python
from cosmos import DbtDag, ProjectConfig, ProfileConfig, ExecutionConfig
from cosmos.profiles import SnowflakeUserPasswordProfileMapping

profile_config = ProfileConfig(
    profile_name="default",
    target_name="dev",
    profile_mapping=SnowflakeUserPasswordProfileMapping(
        conn_id="snowflake_conn", 
        profile_args={"database": "dbt_db", "schema": "dbt_schema"},
    )
)

dbt_snowflake_dag = DbtDag(
    project_config=ProjectConfig("/usr/local/airflow/dags/dbt/data_pipeline"),
    operator_args={"install_deps": True},
    profile_config=profile_config,
    execution_config=ExecutionConfig(
        dbt_executable_path=f"{os.environ['AIRFLOW_HOME']}/dbt_venv/bin/dbt"
    ),
    schedule_interval="@daily",
    start_date=datetime(2023, 9, 10),
    catchup=False,
    dag_id="dbt_dag",
)
```

### Snowflake Connection

Configure the Snowflake connection in the Airflow UI:

![Connection with Snowflake on Airflow UI](./Viz/Connection%20with%20Snowflake%20on%20Airflow%20UI.png)

### DAG Visualization

The resulting DAG shows the complete data pipeline with model dependencies:

![DAG on Airflow UI](./Viz/DAG%20on%20Airflow%20UI.png)

### Task Execution

Each dbt model becomes an Airflow task with proper dependency management:

![Airflow Tasks](./Viz/Airflow%20Tasks.png)


## Project Structure

```
dbt-dag/
├── dags/
│   ├── dbt/
│   │   └── data_pipeline/
│   │       ├── macros/
│   │       │   └── pricing.sql
│   │       ├── models/
│   │       │   ├── staging/
│   │       │   │   ├── stg_tpch_orders.sql
│   │       │   │   ├── stg_tpch_line_items.sql
│   │       │   │   └── tpch_sources.yml
│   │       │   └── marts/
│   │       │       ├── fct_orders.sql
│   │       │       ├── int_orders_items.sql
│   │       │       ├── int_order_items_summary.sql
│   │       │       └── generic_tests.yml
│   │       ├── tests/
│   │       │   ├── fct_orders_date_valid.sql
│   │       │   └── fct_orders_discount.sql
│   │       └── dbt_project.yml
│   └── dbt_dag.py
├── Viz/
│   └── [screenshots]
├── Dockerfile
├── requirements.txt
└── README.md
```

---

## Technologies Used

| Technology | Purpose |
|------------|---------|
| **Snowflake** | Cloud Data Warehouse |
| **dbt** | Data Transformation |
| **Apache Airflow** | Orchestration |
| **Cosmos** | dbt-Airflow Integration |
| **Docker** | Containerization |



