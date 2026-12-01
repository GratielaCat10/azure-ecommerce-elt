# Databricks notebook source
# MAGIC %md
# MAGIC ## 1. Widget

# COMMAND ----------

dbutils.widgets.text("process_date", "2026-11-01")
process_date = dbutils.widgets.get("process_date")
print("Processed day:", process_date)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Import Functions

# COMMAND ----------

# MAGIC %run ./00_common

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. New Functions

# COMMAND ----------

def read_silver(entity):
    """Reads all records from a Silver table."""
    return spark.read.format("delta").load(path("silver", f"{entity}/"))


def write_gold(df, entity, process_date):
    """Writes the processed data to the Gold table, replacing only the specified date if it already exists."""
    n = df.count()
    (df.write.format("delta")
       .mode("overwrite")
       .partitionBy("feed_date")
       .option("replaceWhere", f"feed_date = '{process_date}'")
       .save(path("gold", f"{entity}/")))
    print(f"{entity}: {n} randuri scrise in gold pentru {process_date}")


def export_parquet(df, entity, process_date):
    """Exports the data for the specified date as a single Parquet file for ADF consumption."""
    y, m, d = process_date.split("-")
    export_path = path("gold", f"export/{entity}/{y}/{m}/{d}/")
    df.drop("feed_date").coalesce(1).write.mode("overwrite").parquet(export_path)

day = F.to_date(F.lit(process_date))        

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Customers Gold Delta Table + Parquet

# COMMAND ----------

"""Filters customer data for the specified date and writes it to the Gold layer and exports it as a Parquet file."""

customers = (read_silver("customers")
    .filter(F.col("feed_date") == day)
    .select("customer_id", "customer_name", "customer_email", "city", "country", "segment", "feed_date"))

write_gold(customers, "customers", process_date)
export_parquet(customers, "customers", process_date)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Products Gold Delta Table + Parquet

# COMMAND ----------

"""Filters product data for the specified date and writes it to the Gold layer and exports it as a Parquet file."""

products = (read_silver("products")
    .filter(F.col("feed_date") == day)
    .select("product_id", "product_name", "category", "brand", "list_price", "feed_date"))

write_gold(products, "products", process_date)
export_parquet(products, "products", process_date)


# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Orders Gold Delta Table + Parquet

# COMMAND ----------

"""Combines order and order item data to create order line records with calculated line amounts, then writes them to the Gold layer and exports them as a Parquet file."""

items = read_silver("order_items").filter(F.col("feed_date") == day)

orders = (read_silver("orders")
    .filter(F.col("feed_date") == day)
    .select("order_id", "order_date", "customer_id", "channel", "payment_method", "ship_country"))

order_lines = (items
    .join(orders, "order_id", "inner")                                          
    .withColumn("line_amount",                                                  
                F.round(F.col("unit_price") * F.col("quantity") * (1 - F.col("discount")), 2)
                 .cast("decimal(12,2)"))
    .select("order_id", "line_number", "order_date", "customer_id", "channel",
            "payment_method", "ship_country", "product_id", "quantity",
            "unit_price", "discount", "line_amount", "feed_date"))

write_gold(order_lines, "order_lines", process_date)
export_parquet(order_lines, "order_lines", process_date)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Returns Gold Delta Table + Parquet

# COMMAND ----------

"""Enriches return data with order and product information, then writes it to the Gold layer and exports it as a Parquet file."""

returns_today = read_silver("returns").filter(F.col("feed_date") == day)

order_lines_all = (spark.read.format("delta").load(path("gold", "order_lines/"))
    .select("order_id", "line_number", "order_date", "customer_id", "product_id"))

returns = (returns_today
    .join(order_lines_all, ["order_id", "line_number"], "inner")      
    .select("return_id", "return_date", "order_id", "line_number", "order_date",
            "customer_id", "product_id", "quantity_returned", "refund_amount", "reason", "feed_date"))

write_gold(returns, "returns", process_date)
export_parquet(returns, "returns", process_date)