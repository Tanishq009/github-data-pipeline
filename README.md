# GitHub Data Pipeline

This project builds an end-to-end data pipeline using Databricks and PySpark.

## Dataset
GitHub public event data from:
https://www.gharchive.org/

## Pipeline Steps

1. Fetch GitHub event data from GitHub Archive
2. Store raw files in Unity Catalog Volume
3. Ingest data using PySpark
4. Track processed files using metadata table
5. Monitor pipeline health and success rate

## Technologies Used

- Databricks
- PySpark
- Unity Catalog
- Python
- GitHub

## Project Structure

notebooks/
01_fetch_github_data.py
02_ingestion_pipeline.py
03_pipeline_monitoring.py
