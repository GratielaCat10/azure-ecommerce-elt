
-- =====================================================================
-- STAGING: same columns as the Parquet exports from Gold, in the same order.
-- Truncated and reloaded daily. No keys, no NOT NULL constraints.
-- =====================================================================

IF OBJECT_ID('staging.customers', 'U') IS NULL
BEGIN
    CREATE TABLE staging.customers (
        customer_id    INT,
        customer_name  NVARCHAR(200),
        customer_email NVARCHAR(200),
        city           NVARCHAR(100),
        country        NVARCHAR(100),
        segment        NVARCHAR(50)
    )
    WITH (DISTRIBUTION = ROUND_ROBIN, HEAP);
END;

IF OBJECT_ID('staging.products', 'U') IS NULL
BEGIN
    CREATE TABLE staging.products (
        product_id   INT,
        product_name NVARCHAR(200),
        category     NVARCHAR(100),
        brand        NVARCHAR(100),
        list_price   DECIMAL(10,2)
    )
    WITH (DISTRIBUTION = ROUND_ROBIN, HEAP);
END;

IF OBJECT_ID('staging.order_lines', 'U') IS NULL
BEGIN
    CREATE TABLE staging.order_lines (
        order_id       INT,
        line_number    INT,
        order_date     DATE,
        customer_id    INT,
        channel        NVARCHAR(50),
        payment_method NVARCHAR(50),
        ship_country   NVARCHAR(100),
        product_id     INT,
        quantity       INT,
        unit_price     DECIMAL(10,2),
        discount       DECIMAL(4,2),
        line_amount    DECIMAL(12,2)
    )
    WITH (DISTRIBUTION = ROUND_ROBIN, HEAP);
END;

IF OBJECT_ID('staging.returns', 'U') IS NULL
BEGIN
    CREATE TABLE staging.returns (
        return_id         INT,
        return_date       DATE,
        order_id          INT,
        line_number       INT,
        order_date        DATE,
        customer_id       INT,
        product_id        INT,
        quantity_returned INT,
        refund_amount     DECIMAL(10,2),
        reason            NVARCHAR(100)
    )
    WITH (DISTRIBUTION = ROUND_ROBIN, HEAP);
END;

-- =====================================================================
-- CUSTOMER DIMENSION (SCD2): one row for each version of a customer
-- =====================================================================
IF OBJECT_ID('dwh.dim_customer', 'U') IS NULL
BEGIN
    CREATE TABLE dwh.dim_customer (
        customer_key   INT IDENTITY(1,1) NOT NULL,
        customer_id    INT NOT NULL,
        customer_name  NVARCHAR(200) NOT NULL,
        customer_email NVARCHAR(200) NOT NULL,
        city           NVARCHAR(100) NOT NULL,
        country        NVARCHAR(100) NOT NULL,
        segment        NVARCHAR(50)  NOT NULL,
        valid_from     DATE NOT NULL,
        valid_to       DATE NOT NULL,
        is_current     BIT  NOT NULL,
        CONSTRAINT pk_dim_customer PRIMARY KEY NONCLUSTERED (customer_key) NOT ENFORCED
    )
    WITH (DISTRIBUTION = REPLICATE);
END;

-- =====================================================================
-- PRODUCT DIMENSION (SCD2): one row for each version of a product
-- =====================================================================
IF OBJECT_ID('dwh.dim_product', 'U') IS NULL
BEGIN
    CREATE TABLE dwh.dim_product (
        product_key  INT IDENTITY(1,1) NOT NULL,
        product_id   INT NOT NULL,
        product_name NVARCHAR(200) NOT NULL,
        category     NVARCHAR(100) NOT NULL,
        brand        NVARCHAR(100) NOT NULL,
        list_price   DECIMAL(10,2) NOT NULL,
        valid_from   DATE NOT NULL,
        valid_to     DATE NOT NULL,
        is_current   BIT  NOT NULL,
        CONSTRAINT pk_dim_product PRIMARY KEY NONCLUSTERED (product_key) NOT ENFORCED
    )
    WITH (DISTRIBUTION = REPLICATE);
END;

-- =====================================================================
-- DATE DIMENSION: calendar, populated once (03_dim_date.sql)
-- =====================================================================
IF OBJECT_ID('dwh.dim_date', 'U') IS NULL
BEGIN
    CREATE TABLE dwh.dim_date (
        date_key    INT NOT NULL,
        full_date   DATE NOT NULL,
        [year]      INT NOT NULL,
        [month]     INT NOT NULL,
        month_name  NVARCHAR(20) NOT NULL,
        [day]       INT NOT NULL,
        day_of_week INT NOT NULL,
        day_name    NVARCHAR(20) NOT NULL,
        quarter     INT NOT NULL,
        CONSTRAINT pk_dim_date PRIMARY KEY NONCLUSTERED (date_key) NOT ENFORCED
    )
    WITH (DISTRIBUTION = REPLICATE);
END;

-- =====================================================================
-- FACT 1: order lines (grain: one row per order line)
-- =====================================================================
IF OBJECT_ID('dwh.fact_order_lines', 'U') IS NULL
BEGIN
    CREATE TABLE dwh.fact_order_lines (
        order_id       INT NOT NULL,
        line_number    INT NOT NULL,
        customer_key   INT NOT NULL,
        product_key    INT NOT NULL,
        date_key       INT NOT NULL,
        channel        NVARCHAR(50)  NOT NULL,
        payment_method NVARCHAR(50)  NOT NULL,
        ship_country   NVARCHAR(100) NOT NULL,
        quantity       INT NOT NULL,
        unit_price     DECIMAL(10,2) NOT NULL,
        discount       DECIMAL(4,2)  NOT NULL,
        line_amount    DECIMAL(12,2) NOT NULL
    )
    WITH (DISTRIBUTION = ROUND_ROBIN);
END;

-- =====================================================================
-- FACT 2: returns (grain: one row per return)
-- date_key = return date, order_date_key = date of the returned order
-- =====================================================================
IF OBJECT_ID('dwh.fact_returns', 'U') IS NULL
BEGIN
    CREATE TABLE dwh.fact_returns (
        return_id         INT NOT NULL,
        order_id          INT NOT NULL,
        line_number       INT NOT NULL,
        customer_key      INT NOT NULL,
        product_key       INT NOT NULL,
        date_key          INT NOT NULL,
        order_date_key    INT NOT NULL,
        quantity_returned INT NOT NULL,
        refund_amount     DECIMAL(10,2) NOT NULL,
        reason            NVARCHAR(100) NOT NULL
    )
    WITH (DISTRIBUTION = ROUND_ROBIN);
END;