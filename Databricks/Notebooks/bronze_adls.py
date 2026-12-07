# Databricks notebook source
import pandas as pd

files = [
{"file":"map_cities"},
{"file":"map_cancellation_reasons"},
{"file":"bulk_rides"},
{"file":"map_payment_methods"},
{"file":"map_ride_statuses"},
{"file":"map_vehicle_makes"},
{"file":"map_vehicle_types"}
]

for file in files:

    url = f"https://dluberproject01dev.blob.core.windows.net/raw/ingestion/{file['file']}.json?sp=r&st=2026-12-06T15:34:15Z&se=2027-12-16T23:49:15Z&spr=https&sv=2026-02-06&sr=c&sig=rQY3iOMRwcQZ4E%2B5wU3J3gk%2Fgm5phOkziAW6LUMWxtI%3D"

    df = pd.read_json(url)
    df_spark = spark.createDataFrame(df)

    #Write data to bronze layer
    df_spark.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"uber.bronze.{file['file']}")


# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM uber.bronze.map_cities