
-- =====================================================================
-- 1. dwh.usp_load_dim_customer  (SCD2)
-- =====================================================================
IF OBJECT_ID('dwh.usp_load_dim_customer', 'P') IS NOT NULL
    DROP PROCEDURE dwh.usp_load_dim_customer;

-- Loads the customer dimension using SCD Type 2 to track historical changes.
CREATE PROCEDURE dwh.usp_load_dim_customer
    @process_date DATE
AS
BEGIN
    SET NOCOUNT ON;

    IF OBJECT_ID('tempdb..#changed') IS NOT NULL DROP TABLE #changed;
    CREATE TABLE #changed (customer_id INT NOT NULL) WITH (DISTRIBUTION = ROUND_ROBIN);

    -- 1. Identify staging customers whose attributes differ from their current version.
    INSERT INTO #changed
    SELECT c.customer_id
    FROM dwh.dim_customer c
    JOIN staging.customers s ON s.customer_id = c.customer_id
    WHERE c.is_current = 1
      AND (   c.customer_name  <> s.customer_name
           OR c.customer_email <> s.customer_email
           OR c.city           <> s.city
           OR c.country        <> s.country
           OR c.segment        <> s.segment);

    BEGIN TRY
        BEGIN TRANSACTION;

        -- 2. Close the previous versions of changed customers.
        UPDATE dwh.dim_customer
        SET valid_to = @process_date, is_current = 0
        WHERE is_current = 1
          AND customer_id IN (SELECT customer_id FROM #changed);

        -- 3. Insert new versions for changed customers and new customers.
        INSERT INTO dwh.dim_customer
            (customer_id, customer_name, customer_email, city, country, segment, valid_from, valid_to, is_current)
        SELECT s.customer_id, s.customer_name, s.customer_email, s.city, s.country, s.segment,
               @process_date, '9999-12-31', 1
        FROM staging.customers s
        LEFT JOIN dwh.dim_customer c
               ON c.customer_id = s.customer_id AND c.is_current = 1
        WHERE c.customer_id IS NULL;

        COMMIT TRANSACTION;
    END TRY
    BEGIN CATCH
        IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;
        THROW;
    END CATCH;
END;


-- =====================================================================
-- 2. dwh.usp_load_dim_product  (SCD2)
-- =====================================================================
IF OBJECT_ID('dwh.usp_load_dim_product', 'P') IS NOT NULL
    DROP PROCEDURE dwh.usp_load_dim_product;

-- Loads the product dimension using SCD Type 2 to track historical changes.
CREATE PROCEDURE dwh.usp_load_dim_product
    @process_date DATE
AS
BEGIN
    SET NOCOUNT ON;

    IF OBJECT_ID('tempdb..#changed') IS NOT NULL DROP TABLE #changed;
    CREATE TABLE #changed (product_id INT NOT NULL) WITH (DISTRIBUTION = ROUND_ROBIN);

    -- 1. Identify staging products whose attributes differ from their current version.
    INSERT INTO #changed
    SELECT p.product_id
    FROM dwh.dim_product p
    JOIN staging.products s ON s.product_id = p.product_id
    WHERE p.is_current = 1
      AND (   p.product_name <> s.product_name
           OR p.category     <> s.category
           OR p.brand        <> s.brand
           OR p.list_price   <> s.list_price);

    BEGIN TRY
        BEGIN TRANSACTION;

        -- 2. Close the previous versions of changed products.
        UPDATE dwh.dim_product
        SET valid_to = @process_date, is_current = 0
        WHERE is_current = 1
          AND product_id IN (SELECT product_id FROM #changed);

        -- 3. Insert new versions for changed products and new products.
        INSERT INTO dwh.dim_product
            (product_id, product_name, category, brand, list_price, valid_from, valid_to, is_current)
        SELECT s.product_id, s.product_name, s.category, s.brand, s.list_price,
               @process_date, '9999-12-31', 1
        FROM staging.products s
        LEFT JOIN dwh.dim_product p
               ON p.product_id = s.product_id AND p.is_current = 1
        WHERE p.product_id IS NULL;

        COMMIT TRANSACTION;
    END TRY
    BEGIN CATCH
        IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;
        THROW;
    END CATCH;
END;


-- =====================================================================
-- 3. dwh.usp_load_fact_order_lines
-- =====================================================================
IF OBJECT_ID('dwh.usp_load_fact_order_lines', 'P') IS NOT NULL
    DROP PROCEDURE dwh.usp_load_fact_order_lines;

-- Loads order line data into the fact table, linking each record to the appropriate customer and product dimension versions.
CREATE PROCEDURE dwh.usp_load_fact_order_lines
    @process_date DATE
AS
BEGIN
    SET NOCOUNT ON;

    DECLARE @date_key INT;
    SET @date_key = YEAR(@process_date) * 10000 + MONTH(@process_date) * 100 + DAY(@process_date);

    BEGIN TRY
        BEGIN TRANSACTION;

        -- Rerun: delete the day's fact records and then reload them.
        DELETE FROM dwh.fact_order_lines WHERE date_key = @date_key;

        -- Each order line is assigned the customer and product versions valid on the order date.
        INSERT INTO dwh.fact_order_lines
            (order_id, line_number, customer_key, product_key, date_key, channel, payment_method,
             ship_country, quantity, unit_price, discount, line_amount)
        SELECT s.order_id, s.line_number, c.customer_key, p.product_key, @date_key,
               s.channel, s.payment_method, s.ship_country,
               s.quantity, s.unit_price, s.discount, s.line_amount
        FROM staging.order_lines s
        JOIN dwh.dim_customer c
              ON c.customer_id = s.customer_id
             AND s.order_date >= c.valid_from AND s.order_date < c.valid_to
        JOIN dwh.dim_product p
              ON p.product_id = s.product_id
             AND s.order_date >= p.valid_from AND s.order_date < p.valid_to;

        COMMIT TRANSACTION;
    END TRY
    BEGIN CATCH
        IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;
        THROW;
    END CATCH;
END;


-- =====================================================================
-- 4. dwh.usp_load_fact_returns
-- =====================================================================
IF OBJECT_ID('dwh.usp_load_fact_returns', 'P') IS NOT NULL
    DROP PROCEDURE dwh.usp_load_fact_returns;

-- Loads return data into the fact table, linking each record to the appropriate customer and product dimension versions.
CREATE PROCEDURE dwh.usp_load_fact_returns
    @process_date DATE
AS
BEGIN
    SET NOCOUNT ON;

    DECLARE @date_key INT;
    SET @date_key = YEAR(@process_date) * 10000 + MONTH(@process_date) * 100 + DAY(@process_date);

    BEGIN TRY
        BEGIN TRANSACTION;

        -- Rerun: delete the day's returns based on the return date and then reload them.
        DELETE FROM dwh.fact_returns WHERE date_key = @date_key;

        -- Customer and product versions are selected based on the date of the returned order, not the return date.
        INSERT INTO dwh.fact_returns
            (return_id, order_id, line_number, customer_key, product_key, date_key, order_date_key,
             quantity_returned, refund_amount, reason)
        SELECT s.return_id, s.order_id, s.line_number, c.customer_key, p.product_key, @date_key,
               YEAR(s.order_date) * 10000 + MONTH(s.order_date) * 100 + DAY(s.order_date),
               s.quantity_returned, s.refund_amount, s.reason
        FROM staging.returns s
        JOIN dwh.dim_customer c
              ON c.customer_id = s.customer_id
             AND s.order_date >= c.valid_from AND s.order_date < c.valid_to
        JOIN dwh.dim_product p
              ON p.product_id = s.product_id
             AND s.order_date >= p.valid_from AND s.order_date < p.valid_to;

        COMMIT TRANSACTION;
    END TRY
    BEGIN CATCH
        IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;
        THROW;
    END CATCH;
END;