# Uber Rides Data Engineering Pipeline

A data engineering project that brings together historical Uber ride data and newly generated ride events. The pipeline uses Microsoft Azure Data Lake Storage, Azure Event Hubs, and Databricks to ingest, transform, and organize the data into Bronze, Silver, and Gold layers.

## Project overview

This project has two data sources:

- **Historical data:** Existing ride records and lookup data in `Data/` are ingested into Azure Data Lake Storage.
- **Live events:** `api.py` generates ride confirmations and sends them to Azure Event Hubs.

Databricks reads both sources, processes them through a medallion-style architecture, and prepares the results for analytics:

1. **Bronze** — lands the ingested historical and streaming data.
2. **Silver** — combines and refines the data into a consolidated ride table, including descriptive dimensions.
3. **Gold** — organizes the curated data into fact and dimension tables for downstream analysis.

## Data flow

```mermaid
flowchart LR
    HIST["Historical ride data in Data/"] --> ADLS["Azure Data Lake Storage"]
    API["api.py generates ride events"] --> EH["Azure Event Hubs"]
    ADLS --> DB["Databricks ingestion"]
    EH --> DB
    DB --> BRONZE["Bronze: raw ingested data"]
    BRONZE --> SILVER["Silver: consolidated rides and dimensions"]
    SILVER --> GOLD["Gold: fact and dimension tables"]
```

## Repository structure

| Path | Contents |
| --- | --- |
| `Data/` | Historical ride records (`bulk_rides.json`) and lookup/mapping files for cities, cancellation reasons, payment methods, ride statuses, vehicle makes, and vehicle types. |
| `Databricks/Notebooks/` | Databricks notebooks for working with the Bronze and Silver layers and testing the Gold layer. |
| `Databricks/uber_rides_ingest pipeline/` | Pipeline source files for ingestion and modeling, including Python and SQL files for the Silver consolidated table. |
| `api.py` | FastAPI application that generates a ride confirmation when the booking endpoint is used and sends it to Event Hubs. |
| `connection.py` | Azure Event Hubs producer connection and event-sending function. |
| `data.py` | Generates sample ride confirmation records and their associated ride, vehicle, payment, city, and status values. |
| `templates/` | HTML templates used by the FastAPI application for the booking page and confirmation page. |
| `requirements.txt`, `pyproject.toml`, `uv.lock`, `.python-version` | Python dependency and environment configuration files. |
| `files_array.json` | Repository configuration file. |

## Medallion layers

### Bronze — raw ingestion

The Bronze layer is the landing area for records read from Azure Data Lake Storage and the live stream received through Event Hubs. It preserves ingested data for downstream processing.

### Silver — consolidated data

The Silver layer combines the historical and streaming ride data into a cleaned, consolidated table. Ride attributes are enriched with descriptive dimension information.

### Gold — analytics-ready model

The Gold layer splits the curated data into fact and dimension tables, providing a structured model for reporting and analysis.

## Running the event generator

The FastAPI application exposes a booking page and a `/book` endpoint that generates a ride event and sends it to Azure Event Hubs. Configure the Event Hubs connection settings in your environment before running the application.

```bash
uvicorn api:app --reload
```

The application is available locally at `http://127.0.0.1:8000`.

> **Credentials:** Keep Azure credentials and connection strings out of source control. Supply them through environment variables or another secure secrets-management mechanism.
