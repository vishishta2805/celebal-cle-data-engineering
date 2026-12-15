# Olist PySpark ETL Pipeline

## Overview
A modular PySpark ETL project using the Brazilian E-Commerce Olist dataset.

## Project Structure
- data/raw/: Input CSV datasets (not committed)
- data/processed/: Generated Parquet outputs (not committed)
- src/: Python source code

## Modules
- spark_session.py: Creates the Spark session.
- extract.py: Loads CSV datasets.
- validate.py: Performs data quality checks.
- transform.py: Applies transformations.
- load.py: Saves transformed data as Parquet.
- main.py: Runs the complete ETL pipeline.

## Run the Project

Install dependencies:

pip install -r requirements.txt

Run from the project directory:

python -m src.main
