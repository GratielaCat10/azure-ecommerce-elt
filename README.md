# Azure E-commerce ELT: Data Platform with ADF, Databricks and Synapse

An end-to-end **ELT data platform on Azure** for an online store. Every day the store's system drops five CSV files (customers, products, orders, order lines and returns) into a data lake. A scheduled pipeline copies them into a **bronze / silver / gold** medallion architecture, cleans and models them with PySpark and Delta Lake, and loads a **star schema in Azure Synapse** with **SCD Type 2** history on customers and products and two fact tables (sales and returns).

---

## Table of contents

1. [Overview](#1-overview)
2. [How it works end to end](#2-how-it-works-end-to-end)
3. [Architecture](#3-architecture)
4. [Tech stack](#4-tech-stack)
5. [Repository structure](#5-repository-structure)
6. [Source data](#6-source-data)
7. [Implementation, step by step](#7-implementation-step-by-step)
8. [Design decisions](#8-design-decisions)
9. [Results](#9-results)
10. [Known limitations](#10-known-limitations)
11. [Possible improvements](#11-possible-improvements)
12. [How to reproduce](#12-how-to-reproduce)
13. [Cost control and cleanup](#13-cost-control-and-cleanup)

---

## 1. Overview

**Scenario.** An online store sells products through its website, mobile app and marketplaces. Its transactional system exports one CSV file per table, every day, into a storage account. During the night a pipeline picks the files up, keeps a raw copy, cleans the data, and loads a data warehouse that answers questions such as:

- net sales per day, category, channel and country
- return rate per category and per product
- sales by customer segment **as it was when the order was placed** (which is why customer history matters)
- best-selling products and price evolution

Customers move to another city, change segment, and products change price or category. The warehouse keeps every version, so past sales and returns stay attributed to the correct version of the customer and product.

**What this project demonstrates**

- ELT with the **medallion architecture** on ADLS Gen2
- **Azure Data Factory** orchestration: parameterised datasets, a parent pipeline with `ForEach` calling child pipelines, file-existence checks, notebook and stored procedure activities, and a schedule trigger with time-zone handling
- Data cleaning and modelling with **PySpark** and **Delta Lake** on **Azure Databricks** with **Unity Catalog**
- **Idempotent** loads: any day can be re-run without creating duplicates
- A **star schema with two fact tables** sharing the same dimensions, built in T-SQL stored procedures on a Synapse dedicated SQL pool, with surrogate keys and **SCD Type 2**
- Realistic data quality problems, generated on purpose, and how each layer handles them

---

## 2. How it works end to end

1. **23:00 (Romania time):** a schedule trigger starts the pipeline and passes `process_date`, the current day.
2. **Ingestion:** for each of the five entities, a child pipeline checks that `<entity>_<process_date>.csv` exists in `landing`. If it does not, the pipeline fails immediately with an explicit message. Otherwise the file is copied, byte for byte, into `bronze/<entity>/YYYY/MM/DD/`.
3. **Silver:** Databricks notebooks read the raw CSV files, fix types and formats, standardise values, drop duplicates and invalid rows, and write each entity to a Delta table partitioned by day. Master data (customers, products) is processed before transactions (orders, order lines, returns), because transactions are checked against it.
4. **Gold:** a notebook builds four tables ready for the warehouse: `customers`, `products`, `order_lines` (lines joined with their order, plus the line amount) and `returns` (enriched with customer, product and order date). Each is written to a Delta table and also exported as a single Parquet file for the day.
5. **Staging:** ADF copies the day's Parquet files into four staging tables in Synapse, each emptied before loading.
6. **Warehouse:** stored procedures update the two dimensions with SCD2, then load the two fact tables, looking up the surrogate keys of the customer and product versions valid on the order date.

Each step starts only if the previous one succeeded, so no layer processes missing or incomplete data.

| Layer | Format | Content | Rule |
|---|---|---|---|
| landing | CSV | the files as dropped by the store's system | input only |
| bronze | CSV | exact copy, organised by entity and date | never modified |
| silver | Delta (partitioned by `feed_date`) | cleaned, typed, de-duplicated rows, one table per entity | trusted data |
| gold | Delta (partitioned by `feed_date`) + daily Parquet export | four tables shaped for the warehouse | source for Synapse |
| staging (Synapse) | tables | the current day only | emptied before each load |
| dwh (Synapse) | star schema | two dimensions with history, calendar, two fact tables | final model |

---

## 3. Architecture

```mermaid
flowchart LR
    E[Store system, 5 CSV files per day] --> L[(landing)]
    L -->|ADF Copy per entity| B[(bronze)]
    B -->|Databricks notebooks 01 and 02| S[(silver Delta)]
    S -->|Databricks notebook 03| G[(gold Delta and Parquet export)]
    G -->|ADF Copy per entity| ST[Synapse staging]
    ST -->|Stored procedures| DW[Star schema dwh]
    T[Schedule trigger 23:00] -.-> P{{ADF pipeline pl_daily_ecommerce_elt}}
```

![Architecture](docs/01-architecture.png)

### Pipeline `pl_daily_ecommerce_elt`

```
foreach_entity  (for each of the 5 entities)
   └─ pl_ingest_entity
         check_file (Get Metadata: exists?)
               |
         check_file_exists (If Condition)
            |- True : copy_landing_to_bronze
            '- False: fail_file_missing (Fail activity, error code FileNotFound)
        |
nb_silver_masterdata     (customers, products)
        |
nb_silver_transactions   (orders, order_items, returns)
        |
nb_silver_to_gold        (4 gold tables + Parquet exports)
        |
foreach_staging  (for each of the 4 gold entities)
   └─ pl_load_staging_entity
         copy_gold_to_staging (Parquet -> staging table)
        |
sp_load_dim_customer
        |
sp_load_dim_product
        |
sp_load_fact_order_lines
        |
sp_load_fact_returns
```

![ADF pipeline](docs/04-adf-pipeline.png)

### Star schema

```mermaid
erDiagram
    DIM_CUSTOMER ||--o{ FACT_ORDER_LINES : customer_key
    DIM_PRODUCT  ||--o{ FACT_ORDER_LINES : product_key
    DIM_DATE     ||--o{ FACT_ORDER_LINES : date_key
    DIM_CUSTOMER ||--o{ FACT_RETURNS : customer_key
    DIM_PRODUCT  ||--o{ FACT_RETURNS : product_key
    DIM_DATE     ||--o{ FACT_RETURNS : date_key
    FACT_ORDER_LINES {
        int order_id
        int line_number
        int customer_key FK
        int product_key FK
        int date_key FK
        string channel
        string payment_method
        string ship_country
        int quantity
        decimal unit_price
        decimal discount
        decimal line_amount
    }
    FACT_RETURNS {
        int return_id
        int order_id
        int line_number
        int customer_key FK
        int product_key FK
        int date_key FK
        int order_date_key FK
        int quantity_returned
        decimal refund_amount
        string reason
    }
    DIM_CUSTOMER {
        int customer_key PK
        int customer_id
        string customer_name
        string customer_email
        string city
        string country
        string segment
        date valid_from
        date valid_to
        bit is_current
    }
    DIM_PRODUCT {
        int product_key PK
        int product_id
        string product_name
        string category
        string brand
        decimal list_price
        date valid_from
        date valid_to
        bit is_current
    }
    DIM_DATE {
        int date_key PK
        date full_date
        int year
        int quarter
        int month
        string month_name
        int day
        int day_of_week
        string day_name
    }
```

![Star schema](docs/02-star-schema.png)

---

## 4. Tech stack

| Area | Technology |
|---|---|
| Storage | Azure Data Lake Storage Gen2 (containers `landing`, `bronze`, `silver`, `gold`) |
| Orchestration | Azure Data Factory |
| Transformation | Azure Databricks (PySpark, Delta Lake, Unity Catalog) |
| Warehouse | Azure Synapse Analytics, dedicated SQL pool (DW100c) |
| Data generation | Mockaroo + Python (pandas, numpy) |
| Access | Managed identities, Databricks Access Connector, Unity Catalog external locations |

---

## 5. Repository structure

```
azure-ecommerce-elt/
├── README.md
├── .gitignore
├── data/
│   ├── generator/          # generate_data.py, customers.csv
│   └── sample_input/       # the 15 daily CSV files (5 entities x 3 days)
├── adf/
│   ├── pipeline/           # pl_daily_ecommerce_elt, pl_ingest_entity, pl_load_staging_entity
│   ├── dataset/            # ds_landing_file, ds_bronze_file, ds_gold_export_parquet, ds_synapse_table
│   ├── linkedService/      # ls_adls, ls_databricks, ls_synapse (no secrets)
│   └── trigger/            # tr_daily_2300
├── databricks/
│   ├── 00_common.py
│   ├── 01_silver_masterdata.py
│   ├── 02_silver_transactions.py
│   └── 03_silver_to_gold.py
├── synapse/
│   ├── 01_create_schemas.sql
│   ├── 02_create_tables.sql
│   ├── 03_dim_date.sql
│   └── 04_stored_procedures.sql
└── docs/                   # diagrams and screenshots
```

Placeholders such as `<storage-account>` replace real resource names and must be set to your own values.

---

## 6. Source data

### How the files are generated

Random generators produce new values on every export, which would make the same customer look different on every row. To keep the data controlled and reproducible:

1. **Mockaroo** generates `customers.csv` with 150 rows (`customer_id`, `customer_name`, `customer_email`).
2. **`generate_data.py`** (fixed random seed) assigns cities, countries and segments, defines a catalogue of 40 products with categories, brands and prices, and builds the daily files for **three days** (2026-11-01 to 2026-11-03).

### The five daily files

| File | Content |
|---|---|
| `customers_<date>.csv` | day 1: the 120 existing customers. Later days: only **new or changed** customers |
| `products_<date>.csv` | day 1: the 34 existing products. Later days: only new or changed products |
| `orders_<date>.csv` | 500 orders per day (customer, channel, payment method, ship country) |
| `order_items_<date>.csv` | 1 to 4 lines per order (product, quantity, price at the time of sale, discount) |
| `returns_<date>.csv` | day 1: header only (nothing to return yet). Later days: about 30 returns for lines sold **on earlier days** |

Orders and their lines arrive as separate files, as in an export of tables from a transactional system, and are joined only in gold.

### Intentional data quality problems (handled in silver)

| File | Problems |
|---|---|
| customers | extra spaces, city in upper or lower case, segment variants (`premium`, `VIP `), exact duplicates, a row with no `customer_id`. Missing email (7 customers) and invalid email without `@` (6 customers), consistent across files |
| products | extra spaces, category in upper or lower case, exact duplicates, a fake product with a negative price |
| orders | two date formats (`yyyy-MM-dd` and `dd/MM/yyyy`), channel and payment method variants (`WEB`, `Mobile App`, `Bank Transfer`), exact duplicates, 3 fake orders per day with an unknown customer |
| order_items | missing discount, extra lines with negative quantity (5), discount out of range (3), unknown product (4), unknown order (4), lines of the rejected orders (6), exact duplicates |
| returns | two date formats, returns for a line that does not exist (2), returned quantity higher than the quantity sold (2), exact duplicates |

The serious problems are **extra rows**, not damage to real rows, so the valid data stays intact and the expected counts are predictable.

### Intentional changes between days (for SCD2)

| Entity | Day 2 | Day 3 |
|---|---|---|
| Customers | 8 change city, 3 change segment, 15 new customers | customer 5 moves **a second time**, customer 90 moves, customer 41 changes segment, 15 new customers |
| Products | 3 change list price, 2 change category, 3 new products | 1 changes list price, 3 new products |

---

## 7. Implementation, step by step

### Step 1: Azure resources

**Purpose:** the infrastructure everything else runs on.

- **Resource group** `rg-ecommerce-elt`, holding every resource (one delete removes the whole project).
- **Storage account** with *Hierarchical namespace* enabled (ADLS Gen2) and containers `landing`, `bronze`, `silver`, `gold`.
- **Azure Data Factory**.
- **Azure Databricks** workspace (Premium tier, required for Unity Catalog) with a single-node, dedicated-access cluster that auto-terminates after 20 minutes.
- **Synapse workspace** and a **dedicated SQL pool** `dwh_ecommerce` at the lowest performance level (DW100c).
- A **budget with alerts**, created before any resource.

### Step 2: Access between services

**Purpose:** services must read and write each other's data without storing keys in code.

| Connection | How |
|---|---|
| ADF to storage | ADF managed identity with *Storage Blob Data Contributor*; linked service `ls_adls` |
| Databricks to storage | *Access Connector for Azure Databricks* (managed identity) with *Storage Blob Data Contributor*, a Unity Catalog **storage credential**, and **external locations** for `bronze`, `silver` and `gold` |
| ADF to Databricks | linked service `ls_databricks` using a personal access token, stored encrypted by ADF and never committed |
| ADF to Synapse | linked service `ls_synapse`; the ADF identity is created as a database user (`CREATE USER ... FROM EXTERNAL PROVIDER`) |

A small test notebook receiving a `process_date` widget validated the ADF to Databricks link before building the real notebooks.

### Step 3: Bronze, ingestion with ADF

**Purpose:** keep an untouched copy of every file received, so any day can be reprocessed later.

**Parameterised datasets**

| Dataset | Type | Parameters |
|---|---|---|
| `ds_landing_file` | ADLS Gen2, **Binary** | `file_name` |
| `ds_bronze_file` | ADLS Gen2, **Binary** | `folder_path`, `file_name` |

The **Binary** type copies the file byte by byte; ADF does not parse the CSV, so bronze stays identical to what the source system sent. Parsing happens in Databricks.

**Child pipeline `pl_ingest_entity`** (parameters `entity`, `process_date`):

```
file name   : @concat(pipeline().parameters.entity, '_', pipeline().parameters.process_date, '.csv')
condition   : @activity('check_file').output.exists
False branch: Fail activity, "File <entity>_<date>.csv does not exist in landing"
destination : @concat(pipeline().parameters.entity, '/', formatDateTime(pipeline().parameters.process_date, 'yyyy/MM/dd'))
```

The pipeline fails visibly when a file is missing, instead of silently reprocessing old data.

**Parent pipeline `pl_daily_ecommerce_elt`** (parameters `process_date` and `entities`, an array of the five names): a `ForEach` over `entities` runs `pl_ingest_entity` for each, with *Wait on completion*, so the next activities start only when all five files are in bronze.

### Step 4: Silver, cleaning (`00_common`, `01_silver_masterdata`, `02_silver_transactions`)

**Purpose:** turn raw data into trusted data.

Three notebooks keep the code readable: shared helper functions (`00_common`), master data (`01`) and transactions (`02`). They run in this order because transactions are checked against master data.

Every entity follows the same steps:

1. **Read** the day's CSV from bronze with an explicit schema, all columns as text, so nothing is lost or guessed at read time.
2. **Remove exact duplicates**, then **trim** whitespace on every column.
3. **Convert types**: `int` for keys and quantities, `decimal(10,2)` for prices, `decimal(4,2)` for discounts. Money is never stored as floating point.
4. **Standardise values**: city (`CLUJ-NAPOCA` becomes `Cluj-Napoca`), customer segment (`Standard`, `Premium`, `VIP`), category, channel and payment method (`Mobile App` becomes `mobile_app`), invalid or missing email becomes `unknown`, missing discount becomes `0`, and dates in two formats are parsed.
5. **Filter invalid rows**: missing keys, non-positive price or quantity, discount outside 0-1, return quantity higher than the quantity sold.
6. **Keep only rows whose parent exists** with a `left_semi` join: orders need an existing customer, order lines need an existing product and order, and returns need an existing sold line. This is why orders from an unknown customer never reach the warehouse.
7. **Write** to a Delta table partitioned by `feed_date` (the day the file arrived), using `replaceWhere`:

```python
(df.write.format("delta")
   .mode("overwrite")
   .partitionBy("feed_date")
   .option("replaceWhere", f"feed_date = '{process_date}'")
   .save(silver_path))
```

`replaceWhere` replaces only the processed day's partition. Re-running a day produces no duplicates, a corrected file fully replaces the old rows, and other days are untouched.

Each run prints, per entity, how many rows were read, how many duplicates were removed, how many were rejected by the filters and how many were written, so losses are visible.

### Step 5: Gold, tables shaped for the warehouse (`03_silver_to_gold`)

**Purpose:** prepare one table per warehouse table, from which Synapse is loaded.

| Gold table | Built from |
|---|---|
| `customers` | silver customers, current day (new and changed customers) |
| `products` | silver products, current day |
| `order_lines` | order lines joined with their order (customer, channel, payment method, country) for the current day, plus `line_amount = round(unit_price * quantity * (1 - discount), 2)` |
| `returns` | current day's returns, enriched with the product, the customer and the date of the original order by joining with the order lines and orders of **all days** |

Each table is written twice:

1. a **Delta table** in `gold/<entity>/`, partitioned by `feed_date`, with `replaceWhere`;
2. a **single Parquet file** for the day in `gold/export/<entity>/YYYY/MM/DD/` (`coalesce(1)`, `overwrite`).

The Parquet export exists because ADF's Copy activity cannot read a Delta table (it would also see old file versions). Parquet also keeps data types, so Synapse does not have to guess them.

### Step 6: Synapse model

**Purpose:** define the final structure, optimised for analytical queries.

Schemas: `staging` (temporary, one day) and `dwh` (final model).

| Table | Role | Notes |
|---|---|---|
| `staging.customers`, `.products`, `.order_lines`, `.returns` | landing zone for the day's Parquet files | same columns as the gold exports, `HEAP`, `ROUND_ROBIN`, no constraints |
| `dwh.dim_customer` | who (SCD2) | surrogate key `IDENTITY`, `valid_from`, `valid_to`, `is_current`, `REPLICATE` |
| `dwh.dim_product` | what (SCD2) | same structure |
| `dwh.dim_date` | when | populated once for 2026-2030 (1826 days), key `YYYYMMDD` |
| `dwh.fact_order_lines` | sales | grain: one order line; surrogate keys to the dimensions plus measures |
| `dwh.fact_returns` | returns | grain: one return; `date_key` is the return date, `order_date_key` the date of the returned order |

Design notes:

- A **surrogate key** identifies a *version* of a customer or product, so facts always point to the right version.
- Primary keys are declared `NONCLUSTERED ... NOT ENFORCED`: dedicated pools do not enforce them, so uniqueness comes from `IDENTITY` and from the load logic.
- The active version has `valid_to = '9999-12-31'` instead of `NULL`, which keeps date-range filters simple.
- `fact_order_lines.unit_price` keeps the price actually charged, while `dim_product.list_price` is the list price at that time.

The scripts in `synapse/` can be re-run (`IF OBJECT_ID(...) IS NULL`).

### Step 7: Loading staging and building the star schema

**Staging.** A child pipeline `pl_load_staging_entity` is called by a `ForEach` over `customers`, `products`, `order_lines` and `returns`. Its Copy activity reads `gold/export/<entity>/YYYY/MM/DD/*.parquet` (wildcard, so only data files are loaded) with the COPY command and a pre-copy script `TRUNCATE TABLE staging.<entity>`. Staging therefore always holds exactly one day.

**Stored procedures** (parameter `@process_date`), run in this order because facts need the surrogate keys created by the dimensions:

1. `dwh.usp_load_dim_customer`
2. `dwh.usp_load_dim_product`
3. `dwh.usp_load_fact_order_lines`
4. `dwh.usp_load_fact_returns`

**SCD Type 2** (same logic for customers and products). The master files contain only new or changed entities, so each procedure compares them with the current version:

```sql
-- 1. entities whose attributes differ from their current version
INSERT INTO #changed
SELECT c.customer_id
FROM dwh.dim_customer c
JOIN staging.customers s ON s.customer_id = c.customer_id
WHERE c.is_current = 1
  AND (c.customer_name <> s.customer_name OR c.customer_email <> s.customer_email
    OR c.city <> s.city OR c.country <> s.country OR c.segment <> s.segment);

-- 2. close the old versions
UPDATE dwh.dim_customer
SET valid_to = @process_date, is_current = 0
WHERE is_current = 1 AND customer_id IN (SELECT customer_id FROM #changed);

-- 3. insert new versions (changed entities + brand new entities)
INSERT INTO dwh.dim_customer (...)
SELECT s.customer_id, ..., @process_date, '9999-12-31', 1
FROM staging.customers s
LEFT JOIN dwh.dim_customer c ON c.customer_id = s.customer_id AND c.is_current = 1
WHERE c.customer_id IS NULL;
```

Example: customer 5 moves on day 2 and again on day 3, so it ends with three versions.

| customer_id | city | valid_from | valid_to | is_current |
|---|---|---|---|---|
| 5 | city A | 2026-11-01 | 2026-11-02 | 0 |
| 5 | city B | 2026-11-02 | 2026-11-03 | 0 |
| 5 | city C | 2026-11-03 | 9999-12-31 | 1 |

Intervals are half-open, `[valid_from, valid_to)`, so a given date matches exactly one version.

**Fact loads.** In one transaction, the day's facts are deleted and re-inserted. Each row finds the surrogate keys by joining each dimension on the business key **and** the version valid on the order date:

```sql
JOIN dwh.dim_customer c ON c.customer_id = s.customer_id
                       AND s.order_date >= c.valid_from AND s.order_date < c.valid_to
JOIN dwh.dim_product  p ON p.product_id  = s.product_id
                       AND s.order_date >= p.valid_from AND s.order_date < p.valid_to
```

For returns, the versions are chosen by the **date of the returned order**, not the return date: a return in November for an order in October is linked to the customer as they were in October.

All procedures run inside `BEGIN TRY / BEGIN TRANSACTION / COMMIT`, with `ROLLBACK` and re-throw on error, so a load either completes or leaves the tables as they were.

### Step 8: Orchestration and scheduling

- The **schedule trigger** `tr_daily_2300` runs every day at **23:00** in the Romanian time zone.
- It passes the processing date to the pipeline. The trigger time is UTC, so it is converted first:

```
@formatDateTime(convertFromUtc(trigger().scheduledTime, 'GTB Standard Time'), 'yyyy-MM-dd')
```

- The same `process_date` reaches the file check, the Copy activities, the notebooks (as a base parameter, read with `dbutils.widgets`) and the stored procedures.
- Activities are chained with *On success*, so a failure stops everything downstream.
- A failed run can be restarted from the failed activity (a transient problem, for example a paused SQL pool) or completely (after correcting an input file).

### Step 9: Testing

| Test | Expected result |
|---|---|
| Day 1 | all dimension rows current, sales loaded, no returns |
| Day 2 | changed customers and products have two versions (old closed, new current); returns linked to the versions valid on the original order date |
| Day 3 | customer 5 has three versions with consecutive periods |
| Re-run of the last loaded day | no duplicates in silver, gold or facts; dimension counts unchanged |
| Missing file | the pipeline fails at `fail_file_missing` with a clear message; no notebook runs |
| Dirty data | silver cleans or rejects each injected problem, with the counts printed |
| Scheduled trigger | the pipeline starts by itself and `process_date` equals the current date |

---

## 8. Design decisions

| Decision | Why |
|---|---|
| Binary copy to bronze | the raw layer must be an exact copy; parsing is deferred to Databricks |
| Orders and order lines as separate files, joined in gold | mirrors an export from a transactional system; silver can check the relationship between them |
| Parent pipeline with `ForEach` calling a child pipeline | the same ingestion logic runs for every entity, and the child can be tested on its own |
| Explicit all-string read schema in silver | no silent type inference; conversions are controlled |
| `replaceWhere` on a day-partitioned Delta table | the day is the unit of processing; reruns and corrections replace the whole day |
| Processing is incremental, tables are cumulative | each run touches one day, while silver and gold keep the full clean history |
| Parquet export of the day | ADF Copy cannot read Delta; staging receives only the new day |
| Staging tables | the warehouse needs the data inside the database to compare it with the dimensions (SCD2) and to look up surrogate keys with joins; Copy only moves rows |
| Master data as separate feeds | dimensions change even when the entity has no sale that day |
| Surrogate keys and versioned dimensions | the same customer can have several rows (versions), so the business key is not unique |
| Returns linked to the version valid on the order date | analysis of returns by the customer's attributes at purchase time |
| Managed identity (Access Connector) instead of storage keys | no secrets to leak or rotate |

---

## 9. Results

Verified row counts after the three sample days.

**Silver and gold (rows written per day)**

| Table | Day 1 | Day 2 | Day 3 | Total |
|---|---|---|---|---|
| customers | 120 | 26 | 18 | 164 |
| products | 34 | 8 | 4 | 46 |
| orders | 500 | 500 | 500 | 1500 |
| order_items / order_lines | 1224 | 1235 | 1222 | 3681 |
| returns | 0 | 28 | 30 | 58 |

**Synapse star schema**

| After | `dim_customer` rows (active) | `dim_product` rows (active) | `fact_order_lines` | `fact_returns` |
|---|---|---|---|---|
| Day 1 | 120 (120) | 34 (34) | 1224 | 0 |
| Day 2 | 146 (135) | 42 (37) | 2459 | 28 |
| Day 3 | 164 (150) | 46 (40) | 3681 | 58 |

- Customers with two versions: 9, 12, 18, 23, 27, 34, 41, 45, 56, 67, 78, 90. Customer 5 has three.
- Products with two versions: 3, 8, 9, 14, 15, 22.
- Sales of a customer who moved are split across the city versions valid on each order date, and returns point to the versions valid on the original order date.
- Re-running the last loaded day leaves all counts unchanged.

### Screenshots

| | |
|---|---|
| Successful pipeline run | ![Run](docs/05-adf-run-success.png) |
| Failed run, file missing | ![Missing file](docs/06-adf-run-file-missing.png) |
| Trigger run | ![Trigger](docs/07-adf-trigger-run.png) |
| SCD2 on customers | ![SCD2 customers](docs/10-synapse-scd2-customers.png) |
| SCD2 on products | ![SCD2 products](docs/11-synapse-scd2-products.png) |
| Final counts | ![Counts](docs/12-synapse-counts.png) |

---

## 10. Known limitations

- **Days must be loaded in chronological order.** Re-running an older day after a newer one has been loaded would create false dimension versions. Re-running the *latest* loaded day is safe.
- **Rows rejected in silver are only counted**, not stored, so the reason for a rejection cannot be inspected afterwards.
- **No validation inside Synapse.** A doubly loaded staging table would double the facts (the `TRUNCATE` in the Copy activity is the only protection), and a sale without a matching dimension version is dropped silently by the inner join. Comparing the total amount of staging with the facts after a load catches this.
- **Dimensions come from master feeds.** A correction of a master file for an already loaded day may leave a zero-length dimension version.
- **No file-level checks.** A file with a wrong date on every row would not stop the pipeline.
- **The dedicated SQL pool is not started automatically.** It must be online when the pipeline runs, otherwise the staging copy fails.
- **The Databricks access token expires** and must be renewed in `ls_databricks`.
- The pipeline uses an **interactive cluster**; production workloads usually run on job clusters.

---

## 11. Possible improvements

- A quarantine table for rejected rows, with the reason for rejection
- A load log table in Synapse (rows loaded per run)
- Validation and file-level checks (empty files, wrong dates, duplicate keys)
- Starting and pausing the SQL pool from the pipeline
- Job clusters or Databricks workflows, and Key Vault for secrets
- Dimensions for channel and payment method
- Order status changing over time, handled with `MERGE` in silver
- Alerts on pipeline failure (email or Teams)
- CI/CD for ADF and Databricks through Git integration
- A Power BI report on top of the star schema

---

## 12. How to reproduce

1. **Generate the data.** Create `customers.csv` (150 rows: id, name, email) in Mockaroo, put it next to `data/generator/generate_data.py` and run it (`pip install pandas numpy`). It writes the 15 daily CSV files.
2. **Create the Azure resources** from [Step 1](#step-1-azure-resources) and set a budget alert first.
3. **Configure access** from [Step 2](#step-2-access-between-services): roles, Access Connector, storage credential, external locations, linked services.
4. **Create the Synapse objects.** With the SQL pool online, run the scripts in `synapse/` in order. In `04_stored_procedures.sql`, run each procedure separately (select the block and run), because `CREATE PROCEDURE` must be alone in its batch.
5. **Import the notebooks** from `databricks/` into one folder and set the `STORAGE` variable in `00_common` to your storage account name.
6. **Recreate the ADF objects** from the JSON files in `adf/` (or build them following Steps 3, 7 and 8) and replace placeholders (subscription, resource group, workspace, cluster).
7. **Upload the 15 files** to `landing` and run the pipeline with `process_date` set to `2026-11-01`, then `2026-11-02`, then `2026-11-03`, in this order.
8. **Verify** in Synapse:

```sql
SELECT 'dim_customer' AS tbl, COUNT(*) AS row_count, SUM(CAST(is_current AS INT)) AS active FROM dwh.dim_customer
UNION ALL SELECT 'dim_product', COUNT(*), SUM(CAST(is_current AS INT)) FROM dwh.dim_product
UNION ALL SELECT 'fact_order_lines', COUNT(*), NULL FROM dwh.fact_order_lines
UNION ALL SELECT 'fact_returns', COUNT(*), NULL FROM dwh.fact_returns;
```

9. **Enable the trigger** only when the SQL pool will be online at run time. The trigger needs the files of the current date in `landing`.

> Never commit tokens, passwords or storage keys. Linked service JSON files must not contain secrets.

---

## 13. Cost control and cleanup

- The **dedicated SQL pool** is billed while it is running: pause it after every working session.
- The Databricks cluster auto-terminates after inactivity.
- Keep the **budget alerts** enabled; they warn but do not stop resources.
- Stop the trigger when the project is not in use, otherwise a night run fails if the pool is paused.
- When finished, delete the **resource group** to remove every resource at once (the Databricks managed resource group is removed with the workspace), and revoke the Databricks access token.
