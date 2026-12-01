# Databricks notebook source
# MAGIC %md
# MAGIC ## 1. Widget

# COMMAND ----------

dbutils.widgets.text("process_date", "2026-11-01")
process_date = dbutils.widgets.get("process_date")
print("Processed day:", process_date)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2.Import functions

# COMMAND ----------

# MAGIC %run ./00_common

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Cleaning Orders

# COMMAND ----------

"""Processes and standardizes order data, retaining only orders linked to existing customers, before writing to the Silver layer."""

cols = ["order_id", "order_date", "customer_id", "channel", "payment_method", "ship_country"]

customers_silver = spark.read.format("delta").load(path("silver", "customers/")).select("customer_id").distinct()

orders = read_bronze("orders", cols, process_date)
read_n = orders.count()                                  
orders = orders.dropDuplicates()                            
dedup_n = orders.count()                                
orders = trim_all(orders)                                    

orders = (orders
    .withColumn("order_id", F.col("order_id").cast("int"))                    
    .withColumn("customer_id", F.col("customer_id").cast("int"))
    .withColumn("order_date", parse_date("order_date"))                      
    .withColumn("channel", F.regexp_replace(F.lower(F.col("channel")), "[ -]+", "_"))                  
    .withColumn("payment_method", F.regexp_replace(F.lower(F.col("payment_method")), "[ -]+", "_"))
    .filter(F.col("order_id").isNotNull() & F.col("order_date").isNotNull())  
    .join(customers_silver, "customer_id", "left_semi")                       
    .withColumn("feed_date", F.to_date(F.lit(process_date)))
    .select(*cols, "feed_date")
)

write_silver(orders, "orders", process_date, read_n, dedup_n)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Cleaning Order_items

# COMMAND ----------

"""Processes and standardizes order item data, retaining only records linked to existing products and orders, before writing to the Silver layer."""

cols = ["order_id", "line_number", "product_id", "quantity", "unit_price", "discount"]

products_silver = spark.read.format("delta").load(path("silver", "products/")).select("product_id").distinct()
orders_silver = spark.read.format("delta").load(path("silver", "orders/")).select("order_id").distinct()

items = read_bronze("order_items", cols, process_date)
read_n = items.count()                                  
items = items.dropDuplicates()                                
dedup_n = items.count()                                
items = trim_all(items)                                       

items = (items
    .withColumn("order_id", F.col("order_id").cast("int"))                    
    .withColumn("line_number", F.col("line_number").cast("int"))
    .withColumn("product_id", F.col("product_id").cast("int"))
    .withColumn("quantity", F.col("quantity").cast("int"))
    .withColumn("unit_price", F.col("unit_price").cast("decimal(10,2)"))
    .withColumn("discount", F.coalesce(F.col("discount").cast("decimal(4,2)"),    
                                       F.lit(0).cast("decimal(4,2)")))
    .filter((F.col("quantity") > 0) & (F.col("unit_price") > 0)               
            & (F.col("discount") >= 0) & (F.col("discount") <= 1)
            & F.col("order_id").isNotNull() & F.col("line_number").isNotNull())
    .join(products_silver, "product_id", "left_semi")                         
    .join(orders_silver, "order_id", "left_semi")                             
    .withColumn("feed_date", F.to_date(F.lit(process_date)))
    .select(*cols, "feed_date")
)

write_silver(items, "order_items", process_date, read_n, dedup_n)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Cleaning Returns

# COMMAND ----------

"""Processes and standardizes return data, retaining only valid returns linked to existing order items, before writing to the Silver layer."""

cols = ["return_id", "return_date", "order_id", "line_number", "quantity_returned", "refund_amount", "reason"]

lines_silver = (spark.read.format("delta").load(path("silver", "order_items/"))
                .select("order_id", "line_number", F.col("quantity").alias("quantity_sold")))

returns = read_bronze("returns", cols, process_date)
read_n = returns.count()                                  
returns = returns.dropDuplicates()                            
dedup_n = returns.count()                                
returns = trim_all(returns)                                   

returns = (returns
    .withColumn("return_id", F.col("return_id").cast("int"))                  
    .withColumn("return_date", parse_date("return_date"))                    
    .withColumn("order_id", F.col("order_id").cast("int"))
    .withColumn("line_number", F.col("line_number").cast("int"))
    .withColumn("quantity_returned", F.col("quantity_returned").cast("int"))
    .withColumn("refund_amount", F.col("refund_amount").cast("decimal(10,2)"))
    .withColumn("reason", F.regexp_replace(F.lower(F.col("reason")), "[ -]+", "_"))
    .join(lines_silver, ["order_id", "line_number"], "inner")                 
    .filter(F.col("return_id").isNotNull() & F.col("return_date").isNotNull()
            & (F.col("quantity_returned") > 0)
            & (F.col("quantity_returned") <= F.col("quantity_sold")))         
    .withColumn("feed_date", F.to_date(F.lit(process_date)))
    .select(*cols, "feed_date")
)

write_silver(returns, "returns", process_date, read_n, dedup_n)

# COMMAND ----------

# MAGIC %md
# MAGIC