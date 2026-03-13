# Databricks notebook source
# MAGIC %md
# MAGIC Process raw files and load them into Delta tables

# COMMAND ----------

# DBTITLE 1,Display Available SQL Catalogs in Environment
# MAGIC %sql
# MAGIC SHOW CATALOGS;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.github_pipeline;

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW SCHEMAS IN workspace;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE VOLUME IF NOT EXISTS workspace.github_pipeline.github_raw_volume;

# COMMAND ----------

dbutils.fs.mkdirs("/Volumes/workspace/github_pipeline/github_raw_volume/github_files")

# COMMAND ----------

display(dbutils.fs.ls("/Volumes/workspace/github_pipeline/github_raw_volume/"))

# COMMAND ----------

# DBTITLE 1,Write text file with dbutils.fs.put
dbutils.fs.put("/Volumes/workspace/github_pipeline/github_raw_volume/github_files/test.txt", "pipeline test", overwrite=True)

# COMMAND ----------

display(
    dbutils.fs.ls("/Volumes/workspace/github_pipeline/github_raw_volume/github_files")
)

# COMMAND ----------

dbutils.fs.rm(
"/Volumes/workspace/github_pipeline/github_raw_volume/github_files/test.txt"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ------

# COMMAND ----------

# DBTITLE 1,Define Paths & Create decoded folder
import base64
import gzip

raw_path = "/Volumes/workspace/github_pipeline/github_raw_volume/github_files/"
decoded_path = "/Volumes/workspace/github_pipeline/github_raw_volume/decoded_files/"
dbutils.fs.mkdirs(decoded_path)

# COMMAND ----------

# DBTITLE 1,Read Encoded File
files = dbutils.fs.ls(raw_path)

file_path = files[0].path
print(file_path)

# COMMAND ----------

# DBTITLE 1,Decode Base64 File
encoded_data = dbutils.fs.head(file_path, 100000000)
decoded_bytes = base64.b64decode(encoded_data)

# COMMAND ----------

# DBTITLE 1,Unzip the File
json_data = gzip.decompress(decoded_bytes).decode("utf-8")

# COMMAND ----------

# DBTITLE 1,Download + Decompress in Memory
import requests
import gzip
import json

file_url = "https://data.gharchive.org/2026-03-08-10.json.gz"

response = requests.get(file_url)

decompressed = gzip.decompress(response.content).decode("utf-8")

# COMMAND ----------

# DBTITLE 1,Convert JSON text → Spark DataFrame
import pandas as pd

json_lines = decompressed.split("\n")

records = [json.loads(line) for line in json_lines if line.strip()]

pdf = pd.DataFrame(records)

df_raw = spark.createDataFrame(pdf)

display(df_raw)

# COMMAND ----------

# DBTITLE 1,Extract Important Fields
from pyspark.sql.functions import col, current_timestamp, lit, to_timestamp

df_processed = df_raw.select(
    col("id").alias("event_id"),
    col("type").alias("event_type"),
    col("actor.login").alias("actor_login"),
    col("repo.name").alias("repo_name"),
    to_timestamp(col("created_at")).alias("created_at")
)

# COMMAND ----------

# DBTITLE 1,Add Pipeline Metadata
df_processed = df_processed.withColumn(
    "ingestion_timestamp",
    current_timestamp()
).withColumn(
    "data_source",
    lit("github_archive")
)

# COMMAND ----------

# DBTITLE 1,Write to Master Delta Table
df_processed.write \
.format("delta") \
.mode("append") \
.option("mergeSchema", "true") \
.saveAsTable("workspace.github_pipeline.github_master_data")

# COMMAND ----------

# DBTITLE 1,Verify Data
# MAGIC %sql
# MAGIC SELECT COUNT(*) 
# MAGIC FROM workspace.github_pipeline.github_master_data

# COMMAND ----------

# DBTITLE 1,Remove Duplicate Events
df_dedup = df_processed.dropDuplicates(["event_id"])
display(df_dedup)

# COMMAND ----------

# DBTITLE 1,Create Temporary View
df_dedup.createOrReplaceTempView("github_events_stage")

# COMMAND ----------

# DBTITLE 1,MERGE Into Master Table
# MAGIC %sql
# MAGIC MERGE INTO workspace.github_pipeline.github_master_data AS target
# MAGIC USING github_events_stage AS source
# MAGIC
# MAGIC ON target.event_id = source.event_id
# MAGIC
# MAGIC WHEN MATCHED THEN
# MAGIC UPDATE SET
# MAGIC   target.event_type = source.event_type,
# MAGIC   target.actor_login = source.actor_login,
# MAGIC   target.repo_name = source.repo_name,
# MAGIC   target.created_at = source.created_at,
# MAGIC   target.ingestion_timestamp = source.ingestion_timestamp,
# MAGIC   target.data_source = source.data_source
# MAGIC
# MAGIC WHEN NOT MATCHED THEN
# MAGIC INSERT (
# MAGIC   event_id,
# MAGIC   event_type,
# MAGIC   actor_login,
# MAGIC   repo_name,
# MAGIC   created_at,
# MAGIC   ingestion_timestamp,
# MAGIC   data_source
# MAGIC )
# MAGIC VALUES (
# MAGIC   source.event_id,
# MAGIC   source.event_type,
# MAGIC   source.actor_login,
# MAGIC   source.repo_name,
# MAGIC   source.created_at,
# MAGIC   source.ingestion_timestamp,
# MAGIC   source.data_source
# MAGIC )

# COMMAND ----------

# DBTITLE 1,Check total rows
# MAGIC %sql
# MAGIC SELECT COUNT(*) 
# MAGIC FROM workspace.github_pipeline.github_master_data

# COMMAND ----------

# DBTITLE 1,Check duplicates
# MAGIC %sql
# MAGIC SELECT COUNT(event_id), COUNT(DISTINCT event_id)
# MAGIC FROM workspace.github_pipeline.github_master_data

# COMMAND ----------

# DBTITLE 1,Remove Existing Duplicates
# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE workspace.github_pipeline.github_master_data AS
# MAGIC SELECT 
# MAGIC   id,
# MAGIC   event_type,
# MAGIC   actor,
# MAGIC   repo,
# MAGIC   created_at,
# MAGIC   row_status,
# MAGIC   updated_at,
# MAGIC   event_id,
# MAGIC   actor_login,
# MAGIC   repo_name,
# MAGIC   ingestion_timestamp,
# MAGIC   data_source,
# MAGIC   ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY created_at DESC) AS rn
# MAGIC FROM workspace.github_pipeline.github_master_data
# MAGIC WHERE rn = 1

# COMMAND ----------

# DBTITLE 1,Checking Duplicates again
# MAGIC %sql
# MAGIC SELECT COUNT(event_id), COUNT(DISTINCT event_id)
# MAGIC FROM workspace.github_pipeline.github_master_data

# COMMAND ----------

# DBTITLE 1,Log Pipeline Run
rows = spark.sql("""
SELECT COUNT(*) AS row_count
FROM workspace.github_pipeline.github_master_data
""").collect()[0]["row_count"]

spark.sql(f"""
INSERT INTO workspace.github_pipeline.pipeline_run_log
SELECT
  uuid() AS run_id,
  current_timestamp() AS run_timestamp,
  1 AS files_processed,
  {rows} AS rows_processed,
  'SUCCESS' AS pipeline_status
""")

# COMMAND ----------

# DBTITLE 1,pipeline log table
# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.github_pipeline.pipeline_run_log
# MAGIC ORDER BY run_timestamp DESC

# COMMAND ----------

# DBTITLE 1,pipeline log table using Python
display(
    spark.sql("SELECT * FROM workspace.github_pipeline.pipeline_run_log ORDER BY run_timestamp DESC")
)

# COMMAND ----------

# DBTITLE 1,Pipeline health summary
# MAGIC %sql
# MAGIC SELECT
# MAGIC pipeline_status,
# MAGIC COUNT(*) AS runs
# MAGIC FROM workspace.github_pipeline.pipeline_run_log
# MAGIC GROUP BY pipeline_status

# COMMAND ----------

dbutils.notebook.exit("Ingestion Completed")

# COMMAND ----------

