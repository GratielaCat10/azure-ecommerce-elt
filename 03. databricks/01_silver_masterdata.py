# Databricks notebook source
# MAGIC %md
# MAGIC ## 1. Widget

# COMMAND ----------

dbutils.widgets.text("process_date", "2026-11-01")
process_date = dbutils.widgets.get("process_date")
print("Processed day:", process_date)


# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Import functions

# COMMAND ----------

# MAGIC %run ./00_common

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Cleaning Customers

# COMMAND ----------

"""Processes and standardizes customer data before writing it to the Silver layer."""

cols = ["customer_id", "customer_name", "customer_email", "city", "country", "segment"]

customers = read_bronze("customers", cols, process_date)      
read_n = customers.count()                                 
customers = customers.dropDuplicates()                        
dedup_n = customers.count()                                
customers = trim_all(customers)                               

segment = F.lower(F.col("segment"))

customers = (customers
    .withColumn("customer_id", F.col("customer_id").cast("int"))            
    .withColumn("city", standardize_city("city"))                            
    .withColumn("segment",                                                   
                F.when(segment == "vip", "VIP").otherwise(F.initcap(segment)))
    .withColumn("customer_email",                                            
                F.when(F.col("customer_email").contains("@"), F.lower(F.col("customer_email")))
                 .otherwise("unknown"))
    .filter(F.col("customer_id").isNotNull())                                
    .withColumn("feed_date", F.to_date(F.lit(process_date)))                 
    .select(*cols, "feed_date")
)

write_silver(customers, "customers", process_date, read_n, dedup_n)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Cleaning Products

# COMMAND ----------

"""Processes and standardizes product data before writing it to the Silver layer."""

cols = ["product_id", "product_name", "category", "brand", "list_price"]

products = read_bronze("products", cols, process_date)
read_n = products.count()                                  
products = products.dropDuplicates()                          
dedup_n = products.count()                                
products = trim_all(products)                                 

products = (products
    .withColumn("product_id", F.col("product_id").cast("int"))               
    .withColumn("list_price", F.col("list_price").cast("decimal(10,2)"))
    .withColumn("category", F.initcap(F.lower(F.col("category"))))           
    .filter(F.col("product_id").isNotNull() & (F.col("list_price") > 0))     
    .withColumn("feed_date", F.to_date(F.lit(process_date)))
    .select(*cols, "feed_date")
)

write_silver(products, "products", process_date, read_n, dedup_n)