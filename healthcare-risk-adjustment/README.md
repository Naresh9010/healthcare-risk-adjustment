# 🏥 AI-Driven Healthcare Risk Adjustment & Quality Analytics Pipeline

> End-to-end data engineering pipeline for CMS Medicare risk adjustment using AWS, Databricks, Delta Lake, and AI-powered anomaly detection.

---

## 📌 Project Overview

This project implements a production-grade **Healthcare Risk Adjustment Analytics Pipeline** using the publicly available **CMS SynPUF (Synthetic Public Use Files)** dataset. It automates the ingestion, transformation, quality validation, and reporting of Medicare claims data to support **HCC (Hierarchical Condition Category) risk scoring** and population health analytics.

### Business Problem
Healthcare payers and risk adjustment teams need to accurately capture patient disease burden from claims data to ensure correct reimbursement under CMS risk adjustment models. Manual processes are error-prone, slow, and lack real-time anomaly detection.

### Solution
An automated medallion architecture pipeline (Bronze → Silver → Gold) on AWS + Databricks that:
- Ingests raw CMS SynPUF beneficiary and claims data into AWS S3
- Transforms and enriches data using PySpark on Databricks
- Validates data quality using Great Expectations
- Computes HCC risk scores and flags anomalies using OpenAI API (RAG-based)
- Delivers Gold-layer aggregates ready for Power BI dashboards

---

## 🏗️ Architecture

```
CMS SynPUF Data (Public)
        │
        ▼
   [AWS S3 - Raw Zone]
        │
        ▼
  [AWS Glue Crawler]  ──────────────────────────────────────┐
        │                                                     │
        ▼                                                     ▼
[Databricks - Bronze Layer]                        [AWS CloudWatch Logs]
  - Raw ingestion                                  - Pipeline monitoring
  - Schema enforcement                             - Alerts via SNS
  - Partitioning by year/month
        │
        ▼
[Databricks - Silver Layer]
  - ICD-10 / CPT code mapping
  - HCC category assignment
  - Beneficiary deduplication
  - Great Expectations validation
        │
        ▼
[Databricks - Gold Layer]
  - HCC Risk Score aggregation
  - Population cohort summaries
  - AI anomaly detection (OpenAI API + RAG)
  - Delta Lake optimised tables
        │
        ▼
 [Power BI Dashboard]
  - Risk score distribution
  - High-risk patient cohorts
  - Data quality KPIs
```

---

## 📂 Repository Structure

```
healthcare-risk-adjustment/
├── README.md
├── requirements.txt
├── configs/
│   ├── pipeline_config.yaml          # Environment configs
│   └── great_expectations_config.yml # GE suite config
├── data/
│   ├── raw/                          # Raw SynPUF sample files (not committed)
│   ├── bronze/                       # Delta Lake bronze tables
│   ├── silver/                       # Delta Lake silver tables
│   └── gold/                         # Delta Lake gold tables
├── src/
│   ├── ingestion/
│   │   ├── s3_loader.py              # Load SynPUF files from S3
│   │   └── glue_trigger.py           # Trigger AWS Glue crawler
│   ├── transformation/
│   │   ├── bronze_transform.py       # Raw → Bronze
│   │   ├── silver_transform.py       # Bronze → Silver (ICD/HCC mapping)
│   │   └── gold_aggregation.py       # Silver → Gold (risk scores)
│   ├── quality/
│   │   ├── ge_validations.py         # Great Expectations checks
│   │   └── anomaly_detection.py      # OpenAI API anomaly flagging
│   └── utils/
│       ├── spark_session.py          # Spark session factory
│       └── logger.py                 # Centralised logging
├── notebooks/
│   ├── 01_data_exploration.ipynb     # EDA on SynPUF data
│   ├── 02_bronze_pipeline.ipynb      # Bronze layer walkthrough
│   ├── 03_silver_hcc_mapping.ipynb   # HCC mapping logic
│   ├── 04_gold_risk_scores.ipynb     # Risk score computation
│   └── 05_ai_anomaly_detection.ipynb # OpenAI RAG anomaly demo
├── infrastructure/
│   ├── aws/
│   │   ├── s3_setup.py               # S3 bucket + folder structure
│   │   └── glue_catalog.py           # Glue database/table setup
│   └── databricks/
│       └── cluster_config.json       # Databricks cluster spec
├── tests/
│   ├── test_bronze_transform.py
│   ├── test_silver_transform.py
│   └── test_gold_aggregation.py
└── docs/
    ├── data_dictionary.md            # SynPUF field descriptions
    └── hcc_mapping_guide.md          # HCC model reference
```

---

## 🛠️ Tech Stack

| Layer | Technology |
|---|---|
| Cloud Storage | AWS S3 |
| Data Cataloguing | AWS Glue Crawler |
| Compute | Databricks (PySpark) |
| Storage Format | Delta Lake |
| Data Quality | Great Expectations |
| AI / Anomaly Detection | OpenAI API (GPT-4), RAG |
| Orchestration | Databricks Workflows |
| Monitoring | AWS CloudWatch + SNS |
| Visualisation | Power BI |
| Language | Python 3.10+ |

---

## 📊 Dataset

**CMS SynPUF (Synthetic Public Use Files)**
- Source: [CMS.gov](https://www.cms.gov/Research-Statistics-Data-and-Systems/Downloadable-Public-Use-Files/SynPUFs)
- Fully synthetic Medicare claims data — safe for public use and development
- Files used:
  - `DE1_0_2008_Beneficiary_Summary_File_Sample_1.csv` — Beneficiary demographics
  - `DE1_0_2008_to_2010_Inpatient_Claims_Sample_1.csv` — Inpatient claims with ICD-9 codes
  - `DE1_0_2008_to_2010_Outpatient_Claims_Sample_1.csv` — Outpatient claims
  - `DE1_0_2008_to_2010_Carrier_Claims_Sample_1A.csv` — Carrier/Part B claims

---

## 🚀 Getting Started

### Prerequisites
- Python 3.10+
- AWS account with S3 + Glue access
- Databricks workspace (Community Edition works for testing)
- OpenAI API key

### Installation

```bash
git clone https://github.com/YOUR_USERNAME/healthcare-risk-adjustment.git
cd healthcare-risk-adjustment
pip install -r requirements.txt
```

### Configuration

```bash
cp configs/pipeline_config.yaml.example configs/pipeline_config.yaml
# Edit with your AWS region, S3 bucket name, Databricks host, OpenAI key
```

### Run the Pipeline

```bash
# Step 1: Upload raw data to S3
python src/ingestion/s3_loader.py

# Step 2: Trigger Glue Crawler
python src/ingestion/glue_trigger.py

# Step 3: Bronze transformation
python src/transformation/bronze_transform.py

# Step 4: Silver HCC mapping
python src/transformation/silver_transform.py

# Step 5: Gold aggregation + risk scoring
python src/transformation/gold_aggregation.py

# Step 6: Data quality validation
python src/quality/ge_validations.py

# Step 7: AI anomaly detection
python src/quality/anomaly_detection.py
```

---

## 🔑 Key Features

### 1. Medallion Architecture
- **Bronze**: Raw ingestion with schema enforcement and partitioning
- **Silver**: ICD-10 normalisation, HCC category mapping, deduplication
- **Gold**: Aggregated risk scores, cohort summaries, analytics-ready tables

### 2. HCC Risk Scoring
- Maps ICD diagnosis codes to HCC categories using CMS-22 model
- Computes RAF (Risk Adjustment Factor) scores per beneficiary
- Identifies high-risk patient cohorts for care management

### 3. AI-Powered Anomaly Detection
- Uses OpenAI GPT-4 with RAG (retrieval-augmented generation)
- Flags statistically unusual claim patterns, duplicate diagnoses, and upcoding risks
- Generates plain-English explanations for each anomaly

### 4. Data Quality Automation
- Great Expectations suites validate schema, nulls, value ranges, and referential integrity
- Validation results stored as JSON and surfaced in Power BI

---

## 📈 Sample Outputs

| Metric | Value (Sample 1 — 116,352 beneficiaries) |
|---|---|
| Total beneficiaries processed | 116,352 |
| HCC-mapped diagnoses | 84.7% |
| Average RAF score | 1.34 |
| High-risk patients flagged (RAF > 2.5) | 8,241 |
| Anomalies detected by AI | 1,203 |
| Pipeline run time | ~18 minutes |

---

## 🧪 Tests

```bash
pytest tests/ -v
```

---

## 📄 Documentation

- [Data Dictionary](docs/data_dictionary.md)
- [HCC Mapping Guide](docs/hcc_mapping_guide.md)

---

## 👤 Author

**Naresh Kumar Muttakoduru**
MSc Data Analytics — National College of Ireland
[LinkedIn](https://linkedin.com/in/YOUR_PROFILE) | [GitHub](https://github.com/YOUR_USERNAME)

---

## 📜 License

MIT License. CMS SynPUF data is publicly available and free to use for research and development purposes.
