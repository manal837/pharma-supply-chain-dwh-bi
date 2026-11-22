# Pharmaceutical Supply Chain Data Pipeline — Phase 1

## Overview

Phase 1 implements a PostgreSQL-based ingestion and data quality pipeline for a pharmaceutical supply chain dataset.

The pipeline supports seven data domains:
- Master medicine data
- Manufacturing
- Delivery
- Warehouse inventory
- Sales
- Hospital
- IoT sensor readings

## Architecture

Source CSV/XLSX Files
        |
        v
Python Ingestion Layer
        |
        v
PostgreSQL Raw Tables
        |
        v
Data Quality Validation
        |
        +----> Quarantine (Rejected Records)
        |
        v
PostgreSQL Staging Tables
        |
        v
Data Quality Reporting

## Features

- CSV and Excel ingestion
- PostgreSQL raw and staging layers
- Data validation using configurable business rules
- Duplicate detection
- Rejected-record quarantine
- Batch metadata and ingestion logging
- Command-line ingestion
- File-watcher ingestion
- API-based ingestion
- Data quality reporting
- Automated tests

## Technology Stack

- Python 3.12
- PostgreSQL
- Pandas
- FastAPI
- Pytest

## Setup (Windows PowerShell)

### 1. Create a virtual environment

python -m venv .venv
.\.venv\Scripts\Activate.ps1

### 2. Install dependencies

python -m pip install -r requirements-phase1.txt

### 3. Configure PostgreSQL

Create a local .env file using .env.example as a reference.

Configure PG_DSN with your PostgreSQL connection string.

Do not commit .env or database credentials.

### 4. Initialize the database

python -m ingestion.cli init

### 5. Ingest source files

Place source files in data/raw/.

python -m ingestion.cli load-dir .\data\raw

Alternatively, ingest one file:

python -m ingestion.cli load .\data\raw\01_master_data.csv

### 6. Generate the data quality report

python -m monitoring.dq_report

Report output:

reports/data_quality_report.md

### 7. Run Phase 1 tests

python -m pytest -q tests/test_dq_rules.py tests/test_ingestion_db.py

Set PG_DSN and RAW_DIR in the PowerShell environment before running database and source-data tests.

## Baseline Ingestion Results

| Domain | Records |
|---|---:|
| Master | 63 |
| Manufacturing | 561 |
| Delivery | 999 |
| Warehouse | 112,184 |
| Sales | 500,000 |
| Hospital | 27,216 |
| IoT | 293,425 |
| **Total** | **934,448** |

Baseline results:
- Valid records: 934,448
- Rejected records: 0
- Duplicate records: 0
- Reported data quality: 100%

These results describe the validated baseline dataset and do not imply that all possible error scenarios have been tested.

## Project Scope

This repository submission covers Phase 1: data ingestion, validation, PostgreSQL staging, quarantine, and data quality reporting.

Data warehouse transformations, analytical marts, orchestration, and BI dashboards are planned for subsequent phases.

## Data Availability

Raw source datasets are excluded from version control.

The ingestion pipeline requires the corresponding source CSV/XLSX files to be supplied locally.

## Security

Database credentials and local environment files must not be committed to GitHub.
