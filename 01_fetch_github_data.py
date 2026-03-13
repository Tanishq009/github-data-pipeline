# Databricks notebook source
# MAGIC %md
# MAGIC Download GitHub archive files automatically

# COMMAND ----------

# DBTITLE 1,Generate Latest GitHub File Name
from datetime import datetime, timedelta, timezone

now = datetime.now(timezone.utc) - timedelta(hours=2)

file_name = now.strftime("%Y-%m-%d-%H.json.gz")
file_url = f"https://data.gharchive.org/{file_name}"

print("Latest file:", file_name)

# COMMAND ----------

# DBTITLE 1,Check Metadata Table (Duplicate Protection)
metadata_df = spark.sql(f"""
SELECT *
FROM workspace.github_pipeline.github_file_metadata
WHERE file_name = '{file_name}'
""")

if metadata_df.count() > 0:
    print("File already processed. Skipping download.")
    dbutils.notebook.exit("File already processed")

# COMMAND ----------

# DBTITLE 1,Define Storage Path
import requests

volume_path = f"dbfs:/Volumes/workspace/github_pipeline/github_raw_volume/github_files/{file_name}"

print("Download path:", volume_path)

# COMMAND ----------

# DBTITLE 1,Download the File
import requests
import base64

response = requests.get(file_url)

# Check if file exists
if response.status_code == 404:
    print("File not available yet. Skipping run.")
    dbutils.notebook.exit("File not available yet")

if response.status_code != 200:
    raise Exception(f"Download failed: {response.status_code}")

# Convert binary to base64 string
encoded_content = base64.b64encode(response.content).decode("utf-8")

# Write file to Volume
dbutils.fs.put(
    volume_path,
    encoded_content,
    overwrite=True
)

print("File downloaded successfully")

# COMMAND ----------

# DBTITLE 1,Verify File Download
display(dbutils.fs.ls("/Volumes/workspace/github_pipeline/github_raw_volume/github_files"))

# COMMAND ----------

# DBTITLE 1,Insert Record in Metadata Table
spark.sql(f"""
INSERT INTO workspace.github_pipeline.github_file_metadata
SELECT
'{file_name}' AS file_name,
current_timestamp() AS download_time,
NULL AS processed_time,
NULL AS row_count,
'DOWNLOADED' AS status
""")

# COMMAND ----------

# DBTITLE 1,Check File Download Status and Notify
response = requests.get(file_url, stream=True)

if response.status_code == 200:
    print("Download started")
else:
    print("Failed to download")

# COMMAND ----------

# DBTITLE 1,Save Downloaded File to Local Temporary Directory
local_temp = "/tmp/" + file_name

with open(local_temp, "wb") as f:
    f.write(response.content)

print("File saved locally")

# COMMAND ----------

# DBTITLE 1,List Files in GitHub Raw Volume Directory
display(
    dbutils.fs.ls("/Volumes/workspace/github_pipeline/github_raw_volume/github_files/")
)

# COMMAND ----------

# DBTITLE 1,Fetch GitHub File Metadata from Pipeline Workspace
# MAGIC %sql
# MAGIC SELECT * 
# MAGIC FROM workspace.github_pipeline.github_file_metadata

# COMMAND ----------

# DBTITLE 1,Notify Completion Status of Data Fetching Process
dbutils.notebook.exit("Fetch Completed")

# COMMAND ----------

