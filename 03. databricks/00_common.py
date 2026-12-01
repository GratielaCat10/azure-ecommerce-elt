# Databricks notebook source
# MAGIC %md
# MAGIC ## 1. Import + Path

# COMMAND ----------


from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType

STORAGE = "storageecommerce1"      


def path(container, folder):
    """Builds the path to a folder in storage."""
    return f"abfss://{container}@{STORAGE}.dfs.core.windows.net/{folder}"


# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Functions

# COMMAND ----------

def read_bronze(entity, columns, process_date):
    """Reads the day's file from the Bronze layer."""
    y, m, d = process_date.split("-")
    file = path("bronze", f"{entity}/{y}/{m}/{d}/{entity}_{process_date}.csv")
    schema = StructType([StructField(c, StringType()) for c in columns])
    return spark.read.option("header", True).schema(schema).csv(file)


def trim_all(df):
    """Trims whitespace and converts empty strings to NULL."""
    for c in df.columns:
        t = F.trim(F.col(c))
        df = df.withColumn(c, F.when(t == "", F.lit(None)).otherwise(t))
    return df
   

def parse_date(col_name):
    """Attempts to parse the column values as dates using two different formats."""
    c = F.col(col_name)
    return F.coalesce(F.try_to_date(c, F.lit("yyyy-MM-dd")),
                      F.try_to_date(c, F.lit("dd/MM/yyyy")))


def standardize_city(col_name):
    """Standardizes city names by converting them to title case and replacing spaces with hyphens."""
    c = F.lower(F.col(col_name))
    return F.regexp_replace(F.initcap(F.regexp_replace(c, "-", " ")), " ", "-")


def write_silver(df, entity, process_date, read_n, dedup_n):
    """Writes the processed data to the Silver layer, replacing existing data for the specified date and reporting row counts."""
    written_n = df.count()
    (df.write.format("delta")
       .mode("overwrite")
       .partitionBy("feed_date")
       .option("replaceWhere", f"feed_date = '{process_date}'")
       .save(path("silver", f"{entity}/")))
    print(f"{entity} | read rows: {read_n} | dropped duplicates: {read_n - dedup_n} | "
          f"rejected rows after filtering: {dedup_n - written_n} | written rows: {written_n}")