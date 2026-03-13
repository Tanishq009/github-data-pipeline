# Databricks notebook source
# MAGIC %md
# MAGIC Monitor metadata and pipeline health
# MAGIC
# MAGIC # GitHub Data Pipeline Monitoring
# MAGIC
# MAGIC This notebook performs monitoring and validation checks for the GitHub ingestion pipeline.
# MAGIC
# MAGIC Checks included:
# MAGIC - Pipeline run logs
# MAGIC - File metadata tracking
# MAGIC - Duplicate event validation
# MAGIC - Row count validation

# COMMAND ----------

# DBTITLE 1,Check Pipeline Run Logs
# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.github_pipeline.pipeline_run_log
# MAGIC ORDER BY run_timestamp DESC

# COMMAND ----------

# DBTITLE 1,Check Metadata Table
# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.github_pipeline.github_file_metadata
# MAGIC ORDER BY download_time DESC

# COMMAND ----------

# DBTITLE 1,Check Total Data in Master Table
# MAGIC %sql
# MAGIC SELECT COUNT(*) AS total_records
# MAGIC FROM workspace.github_pipeline.github_master_data

# COMMAND ----------

# DBTITLE 1,Check Duplicate Events
# MAGIC %sql
# MAGIC SELECT
# MAGIC COUNT(event_id) AS total_events,
# MAGIC COUNT(DISTINCT event_id) AS unique_events
# MAGIC FROM workspace.github_pipeline.github_master_data

# COMMAND ----------

# DBTITLE 1,Check Latest Events Ingested
# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.github_pipeline.github_master_data
# MAGIC ORDER BY created_at DESC
# MAGIC LIMIT 10

# COMMAND ----------

# DBTITLE 1,Pipeline Health Summary
# MAGIC %sql
# MAGIC SELECT
# MAGIC pipeline_status,
# MAGIC COUNT(*) AS total_runs
# MAGIC FROM workspace.github_pipeline.pipeline_run_log
# MAGIC GROUP BY pipeline_status

# COMMAND ----------

# DBTITLE 1,Quick Health Metric
# MAGIC %sql
# MAGIC SELECT
# MAGIC COUNT(*) AS total_runs,
# MAGIC SUM(CASE WHEN pipeline_status='SUCCESS' THEN 1 ELSE 0 END) AS success_runs,
# MAGIC SUM(CASE WHEN pipeline_status='FAILED' THEN 1 ELSE 0 END) AS failed_runs,
# MAGIC ROUND(100 * SUM(CASE WHEN pipeline_status='SUCCESS' THEN 1 ELSE 0 END) / COUNT(*), 2) AS success_rate_percent,
# MAGIC ROUND(100 * SUM(CASE WHEN pipeline_status='FAILED' THEN 1 ELSE 0 END) / COUNT(*), 2) AS failure_rate_percent
# MAGIC FROM workspace.github_pipeline.pipeline_run_log

# COMMAND ----------

# DBTITLE 1,See Which Runs Failed
# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.github_pipeline.pipeline_run_log
# MAGIC WHERE pipeline_status = 'FAILED'
# MAGIC ORDER BY run_timestamp DESC

# COMMAND ----------

# DBTITLE 1,Pipeline Run Monitoring
# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.github_pipeline.pipeline_run_log
# MAGIC ORDER BY run_timestamp DESC

# COMMAND ----------

# DBTITLE 1,Data Quality Check
# MAGIC %sql
# MAGIC SELECT
# MAGIC COUNT(event_id) AS total_rows,
# MAGIC COUNT(DISTINCT event_id) AS unique_events
# MAGIC FROM workspace.github_pipeline.github_master_data

# COMMAND ----------

# DBTITLE 1,Data Growth Monitoring
# MAGIC %sql
# MAGIC SELECT
# MAGIC DATE(created_at) AS event_date,
# MAGIC COUNT(*) AS total_events
# MAGIC FROM workspace.github_pipeline.github_master_data
# MAGIC GROUP BY event_date
# MAGIC ORDER BY event_date

# COMMAND ----------

