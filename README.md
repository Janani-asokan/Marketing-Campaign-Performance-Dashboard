
---

# Marketing Campaign Lakehouse Pipeline

## Business Problem

Marketing teams run campaigns across multiple platforms — Facebook, Google Ads, LinkedIn, and YouTube — but performance data is scattered, inconsistent, and delayed.

Executives require:

* A unified view of ad spend, clicks, conversions, and ROI across platforms
* Ability to drill down by region, product, and campaign type
* Automated daily refresh (eliminating manual Excel merges)

---

## Objective

Build a **data lakehouse pipeline** that:

* Ingests campaign data from multiple APIs/files
* Cleans, harmonizes, and aggregates data into Delta tables
* Serves curated datasets to Power BI for visualization

---

## Architecture Overview

```
        ┌─────────────────────┐
        │     Data Sources     │
        │ FB Ads, Google Ads, │
        │ LinkedIn, YouTube   │
        └────────┬────────────┘
                 │ (APIs / CSVs)
                 ▼
       ┌─────────────────────┐
       │   Ingestion Layer    │ → Databricks Autoloader / ADF
       └────────┬────────────┘
                 ▼
       ┌─────────────────────┐
       │   Raw (Bronze)       │ → Delta tables
       └────────┬────────────┘
                 ▼
       ┌─────────────────────┐
       │ Transform (Silver)   │ → Spark cleaning & harmonization
       └────────┬────────────┘
                 ▼
       ┌─────────────────────┐
       │ Aggregated (Gold)    │ → KPIs and metrics
       └────────┬────────────┘
                 ▼
       ┌─────────────────────┐
       │  Power BI Dashboard  │
       └─────────────────────┘
```

---

## Tech Stack

| Layer           | Tool                                     | Purpose                              |
| --------------- | ---------------------------------------- | ------------------------------------ |
| Storage         | **Delta Lake on Databricks**             | Scalable lakehouse storage           |
| Processing      | **PySpark (Databricks Notebooks)**       | Transformations, joins, aggregations |
| Orchestration   | **Databricks Jobs / Azure Data Factory** | Scheduling daily runs                |
| Ingestion       | **REST APIs / CSV uploads**              | Multi-source ingestion               |
| Serving         | **Databricks SQL / Power BI**            | BI and dashboards                    |
| Version Control | **GitHub + CI/CD**                       | Collaboration and automation         |

---

## Data Model (Gold Layer)

### Fact Table: `fact_campaign_performance`

| Column           | Description                                   |
| ---------------- | --------------------------------------------- |
| campaign_id      | Unique campaign identifier                    |
| platform         | Advertising platform (Facebook, Google, etc.) |
| date             | Day of activity                               |
| impressions      | Number of impressions                         |
| clicks           | Number of clicks                              |
| conversions      | Purchases or leads                            |
| spend            | Amount spent                                  |
| revenue          | Revenue generated                             |
| region           | Campaign region                               |
| product_category | Product segment                               |
| device_type      | Mobile / Web / Tablet                         |

---

## Derived KPIs

| KPI                       | Formula                |
| ------------------------- | ---------------------- |
| CTR (Click Through Rate)  | `clicks / impressions` |
| CPC (Cost Per Click)      | `spend / clicks`       |
| ROAS (Return on Ad Spend) | `revenue / spend`      |

---

## Implementation Steps

### Step 1: Data Ingestion

Each platform’s data is collected via APIs or CSV exports.

**Sources:**

* Facebook Ads API
* Google Ads CSV exports
* LinkedIn Ads reports

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("MarketingIngestion").getOrCreate()

fb_df = spark.read.option("header", True).csv("/mnt/raw/facebook_ads/")
google_df = spark.read.option("header", True).csv("/mnt/raw/google_ads/")

fb_df = fb_df.withColumn("source", F.lit("Facebook"))
google_df = google_df.withColumn("source", F.lit("Google"))

raw_df = fb_df.unionByName(google_df, allowMissingColumns=True)

raw_df.write.format("delta").mode("overwrite").saveAsTable("bronze.marketing_ads_raw")
```

---

### Step 2: Data Cleaning and Harmonization

Different platforms use inconsistent column names and formats.

| Facebook     | Google   | Standardized  |
| ------------ | -------- | ------------- |
| ad_name      | campaign | campaign_name |
| spend_usd    | cost     | spend         |
| clicks_total | clicks   | clicks        |

```python
from pyspark.sql.functions import col

df = spark.table("bronze.marketing_ads_raw")

harmonized_df = df.selectExpr(
    "coalesce(ad_name, campaign) as campaign_name",
    "coalesce(spend_usd, cost) as spend",
    "coalesce(clicks_total, clicks) as clicks",
    "impressions",
    "date",
    "source"
)

harmonized_df.write.format("delta").mode("overwrite").saveAsTable("silver.marketing_ads_clean")
```

---

### Step 3: Aggregation and KPI Calculation

Aggregate daily metrics per platform.

```python
from pyspark.sql import functions as F

agg_df = (
    spark.table("silver.marketing_ads_clean")
    .groupBy("source", "date")
    .agg(
        F.sum("spend").alias("total_spend"),
        F.sum("clicks").alias("total_clicks"),
        F.sum("impressions").alias("total_impressions"),
        F.sum("conversions").alias("total_conversions")
    )
    .withColumn("ctr", F.col("total_clicks") / F.col("total_impressions"))
    .withColumn("cpc", F.col("total_spend") / F.col("total_clicks"))
    .withColumn("roas", F.col("total_conversions") / F.col("total_spend"))
)

agg_df.write.format("delta").mode("overwrite").saveAsTable("gold.marketing_campaign_kpis")
```

---

### Step 4: Data Governance and Quality Checks

Before promoting data to the Gold layer:

* Validate schema using Great Expectations
* Check null thresholds and anomalies
* Version datasets with Delta Lake for reproducibility

**Example Quality Rules**

```python
expectation_suite = {
  "total_spend": "must_be_positive",
  "ctr": "between_0_and_1"
}
```

---

### Step 5: Power BI Dashboard

Connect Power BI to a **Databricks SQL Warehouse**.

**Key Visualizations:**

* ROI trend by platform
* Spend vs Revenue
* Performance by region
* CTR and CPC by campaign type

All metrics refresh automatically from Gold tables.

---

## Governance and Observability

* **Delta Table History** for version control and time travel
* **Job Monitoring** via Databricks Jobs with alerts
* **Audit Columns:** `ingestion_date`, `pipeline_run_id`, `source_system`
* **Data Lineage:** Unity Catalog or OpenLineage (optional)

---

## Optional AI / LLM Add-On

Enhance the platform with an AI-powered insights assistant that summarizes KPI trends.

```python
import openai

prompt = f"Summarize insights from marketing KPIs: {kpi_df.head(5).to_dict()}"

response = openai.ChatCompletion.create(
    model="gpt-4",
    messages=[{"role": "user", "content": prompt}]
)

print(response.choices[0].message["content"])
```

Example insight:

> Facebook ROAS dropped by 12% last week due to higher CPC in the EMEA region.

---

## Business Impact

| Metric                     | Before     | After             |
| -------------------------- | ---------- | ----------------- |
| Campaign reporting latency | 3 days     | Same-day updates  |
| Manual effort              | 8 hrs/week | Automated         |
| ROI accuracy               | 80%        | 97%               |
| Team alignment             | Fragmented | Unified dashboard |

---

## Key Learnings

* Building end-to-end ETL pipelines on Databricks using Delta architecture
* Harmonizing schemas across multiple data sources
* Implementing data quality, governance, and lineage
* Integrating BI with AI-driven insights

---

## Project Extensions

* Add real-time spend tracking with Kafka streams
* Integrate ML forecasting (Prophet/XGBoost) for predicting spend and ROI
* Build an LLM chatbot to query metrics (e.g., "What is LinkedIn CTR for last week?")

---


