# AirWatch Indonesia

## Pemantauan Kualitas Udara Nasional Berbasis Big Data

AirWatch Indonesia merupakan sistem pemantauan kualitas
udara nasional yang mengintegrasikan data atmosfer CAMS
dan data meteorologi Open-Meteo menggunakan arsitektur
Big Data terdistribusi.

## Dataset

Snapshot eksperimen awal:
- Periode: 1 Januari 2023 - 2 Desember 2026
- Cakupan: 38 provinsi Indonesia
- Data CAMS: 1.305.984 record
- Data Weather: 1.305.984 record
- Total: 2.611.968 record hourly
- Data harian terintegrasi: 54.416 record

Data merepresentasikan titik koordinat perwakilan provinsi,
bukan rata-rata seluruh wilayah provinsi atau pengukuran
langsung dari seluruh stasiun pemantauan.

## Technology Stack

- Python: Data ingestion
- Apache Hadoop HDFS: Distributed storage
- Apache Spark: Distributed processing
- Delta Lake: Bronze, Silver, Gold
- Elasticsearch: Search and serving layer
- Kibana: Technical visualization
- Flask dan Gunicorn: Web application
- Leaflet dan Chart.js: Dashboard visualization
- Docker Compose: Container orchestration
- Cron: Automated scheduling

## Architecture

Data Sources
    -> Python Collector
    -> HDFS Landing
    -> Delta Lake Bronze
    -> Data Quality Validation
    -> Delta Lake Silver
    -> Delta Lake Gold
    -> Data Integration
    -> Spark Analytics
    -> Elasticsearch
    -> Public and Admin Dashboard

## Main Features

- National air quality monitoring
- Historical data exploration
- Provincial comparison
- Spatial visualization
- Weather and air quality forecast
- Rolling Z-score anomaly detection
- Pearson correlation analysis
- Incremental data processing
- Data quality validation
- Data governance and lineage
- Infrastructure monitoring
- Automated daily pipeline

## Project Structure

collector/      Data collection
config/         Configuration
governance/     Data governance and contracts
monitoring/     Infrastructure monitoring
spark/jobs/     Spark processing jobs
scripts/        Automation and setup
static/         Dashboard assets
templates/      Dashboard templates
tests/          Testing scripts
data/           Local datasets (not included in Git)
logs/           Experiment logs (not included in Git)

## Initial Setup

Requirements:
- Linux or WSL2
- Docker Engine
- Docker Compose
- Python 3

Copy the environment template:

    cp .env.example .env

Configure passwords and tokens before starting services.

    docker compose up -d
    docker compose ps

Initialize HDFS directories, Elasticsearch mappings,
access roles, and historical datasets before executing
the production pipeline.

## Daily Pipeline

Manual execution:

    bash scripts/run_daily_master.sh

Dry run:

    bash scripts/run_daily_master.sh --dry-run

The daily scheduler is configured for 06:00 WIB.

## Local Access

- Public Dashboard: http://localhost:8000
- Admin Dashboard: http://localhost:8000/admin
- HDFS NameNode: http://localhost:9870
- Spark Master: http://localhost:8080
- Elasticsearch: http://localhost:9200
- Kibana: http://localhost:5601

Service availability depends on container configuration.

## Experimental Results

- Integrated daily records: 54.416
- Anomaly records: 4.102
- Correlation results: 1.596
- HDFS replication factor: 2
- Full Weather ETL: approximately 109 seconds
- Data integration: approximately 21 seconds
- Weather incremental test: 30.973 seconds
- Weather idempotency test: PASSED

Results were obtained from the local development environment.

## Data Sources

- Copernicus Atmosphere Monitoring Service (CAMS)
- Open-Meteo Air Quality API
- Open-Meteo Historical Weather API

## Limitations

- Model-based atmospheric and meteorological data
- One representative coordinate per province
- Historical weather availability may be delayed
- Correlation does not imply causation
- Production security requires additional configuration
- Weather governance is less comprehensive than CAMS V8

## Security

Never commit .env, passwords, API tokens, raw datasets,
private logs, or infrastructure backups to GitHub.

## Project Status

Academic Big Data implementation.
Developed for the Master of Computer Science program,
Universitas Gadjah Mada.
