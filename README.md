# Databricks-Flight-Booking-Data-Pipeline
🚀 Project Overview
This project implements an industry-grade data engineering pipeline using modern cloud technologies to process flight booking data through a Medallion Architecture. The solution demonstrates real-world scenarios including incremental data ingestion, declarative transformations, dynamic dimensional modeling with Slowly Changing Dimensions (SCD), and SQL-first transformations with DBT.
## 🏗️ Architecture
```mermaid
graph TB
    A[CSV Source Files] --> B[Autoloader Incremental Ingestion]
    B --> C[Bronze Layer Tables]
    C --> D[Lakeflow Declarative Pipelines]
    D --> E[Silver Layer Tables]
    E --> F[Dynamic SCD Builder]
    E --> G[Dynamic Fact Table Builder]
    F --> H[Gold Layer Tables]
    G --> H
    
    subgraph "Databricks Unity Catalog"
        subgraph "bronze_schema" 
            C
        end
        subgraph "silver_schema"
            E
        end
        subgraph "gold_schema"
            H
        end
    end
    
    H --> I[Databricks SQL Warehouse<br/>Compute Endpoint]
    
    I --> K[DBT Connection<br/>Server Hostname + HTTP Path<br/>Access Token]
    K --> L[DBT Transformations]
    L --> M[DBT Creates/Updates Tables]
    M --> H
```
## 🛠 Tech Stack

| Layer | Technology | Purpose |
|-------|------------|---------|
| **Compute & Platform** | Databricks Free Edition | Unified data analytics platform |
| **Storage** | Delta Lake | ACID transactions, schema evolution |
| **Ingestion** | Spark Structured Streaming + Autoloader | Incremental file processing |
| **Transformation** | Lakeflow Declarative Pipelines | Declarative ETL with data quality |
| **Orchestration** | Databricks Workflows | Pipeline orchestration & scheduling |
| **Data Modeling** | Dynamic Notebooks (Python) | SCD Type 1 & fact table builders |
| **SQL Transformation** | DBT (Data Build Tool) | SQL-first transformation workflows |

🔄 Key Features
Medallion Architecture Implementation
Bronze Layer: Raw incremental ingestion using Autoloader with schema evolution
Silver Layer: Data cleaning, quality checks, and basic transformations
Gold Layer: Business-ready star schema with SCD Type 1 dimensions

Incremental Data Processing
Autoloader: Idempotent file ingestion with checkpointing
Schema Evolution: Automatic handling of new columns
CDC (Change Data Capture): Timestamp-based incremental processing

Dynamic Data Modeling
Parameterized SCD Builder: Configurable dimension table creation
Dynamic Fact Table Builder: Programmatic star schema generation
Surrogate Key Management: Automated key generation and management

Production-Grade Features
Data Quality Enforcement: Expectations with warn/fail/drop actions
Declarative Pipelines: Lakeflow for minimal boilerplate code
Reusable Notebooks: Dynamic parameterization for multiple tables
Orchestration: Databricks workflows with control flow

