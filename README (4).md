# QuickCart – PySpark E-Commerce Data Engineering Pipeline

**HCL Hackathon | Day 5 | 25 December 2026**

## 1. Project Overview

QuickCart is an end-to-end e-commerce data engineering project developed using Python and Apache Spark (PySpark). The pipeline generates, ingests, validates, cleans and integrates order, customer, product, payment and delivery data to produce business reports and curated analytical datasets.

The project demonstrates distributed data processing, schema management, data quality, joins, aggregations, window functions, partitioned Parquet storage, performance experiments and source-to-output reconciliation.

## 2. Problem Statement

E-commerce businesses generate large volumes of transactional data from multiple sources. Missing values, duplicate keys, malformed dates, invalid quantities and incomplete payment or delivery information can affect reporting accuracy. QuickCart addresses these challenges through a structured data processing pipeline that prepares reliable data for business analysis while retaining exceptions for investigation.

## 3. Objectives

- Generate reproducible synthetic e-commerce datasets.
- Ingest CSV files using explicit Spark schemas and profile source data.
- Identify invalid, duplicate and unmatched records.
- Integrate customer, product, payment and delivery information with order lines.
- Calculate revenue, category sales, channel sales and customer spending.
- Apply Spark Window functions for ranking and cumulative analytics.
- Store curated data in monthly partitioned Parquet format.
- Compare join strategies and investigate storage optimization.
- Reconcile sales totals and validate final outputs.

## 4. Technologies Used

| Technology | Purpose |
|---|---|
| Python | Data generation and pipeline development |
| Apache Spark / PySpark | Distributed data processing |
| Spark DataFrame API | Filtering, joins and aggregations |
| Spark SQL functions | Transformations and business calculations |
| Window functions | Ranking, cumulative revenue and latest records |
| CSV | Raw data and analytical reports |
| Apache Parquet | Columnar curated data storage |
| Google Colab | Notebook execution and validation |
| VS Code / Windows PowerShell | Local script development and execution |
| Java / Hadoop utilities | Local Spark environment configuration |

## 5. Project Architecture

```mermaid
flowchart TD
    A[Five synthetic CSV datasets] --> B[Member 1: Generation and ingestion]
    B --> C[Member 2: Data quality and cleansing]
    C --> D[Cleaned datasets]
    C --> E[Rejected records and quality reports]
    D --> F[Member 3: Integration and business metrics]
    F --> G[Integrated sales and business reports]
    G --> H[Member 4: Window analytics and Parquet storage]
    H --> I[Monthly partitioned Parquet and analytics]
    I --> J[Member 5: Performance and final validation]
    G --> J
    J --> K[Reconciliation and validated outputs]
```

## 6. Dataset Description

All five source files were generated using a fixed random seed. Controlled quality issues were deliberately introduced to test validation logic.

| Dataset | Description | Source rows |
|---|---|---:|
| orders.csv | Order-line transactions | 100,008 |
| customers.csv | Customer master | 5,001 |
| products.csv | Product master | 1,001 |
| payments.csv | Payment events, including split payments | 49,852 |
| deliveries.csv | Delivery events | 49,902 |
| **Total** | **Excluding headers** | **205,764** |

The normal order dataset contains 50,000 distinct orders with two product lines per order. Eight additional order rows were introduced for quality testing. Discount is treated as a monetary amount per order line under the team's agreed assumption.

## 7. Team Members and Responsibilities

| Member | Name | HCL ID | Responsibility |
|---|---|---|---|
| 1 | Dharnish V | HCLTFP2263841 | Data generation and ingestion |
| 2 | S A Tharun | HCLTFP2283977 | Data quality and cleansing |
| 3 | Bhuvanesh L | HCLTFP2299117 | Data integration and business metrics |
| 4 | Dharun P | HCLTFP2170249 | Window functions and Parquet storage |
| 5 | K H Reethika | HCLTFP2299821 | Performance, reconciliation and final validation |

## 8. Technical Implementation

### Phase 1 – Data Generation and Ingestion

- Generate five CSV files using Python's CSV module and deterministic random generation.
- Create a SparkSession and define explicit schemas using StructType and StructField.
- Use StringType, IntegerType and DecimalType as appropriate.
- Validate headers, inspect schemas, display sample rows and count records.
- Use permissive CSV parsing and inspect `_corrupt_record` for malformed data.
- Calculate null counts and compare explicit schemas with inferred schemas.
- Retain raw data for downstream quality checks.

Deliverables: `generate_data.py`, `ingestion.py`, `ingestion_summary.csv`, `null_counts.csv` and source CSV files.

### Phase 2 – Data Quality and Cleansing

Apply the following validation rules:

- Required order, customer and product identifiers must be present.
- Quantity and unit price must be valid positive numbers.
- Discount must be non-negative and must not exceed gross amount.
- Order dates must follow `yyyy-MM-dd`.
- Sales channels must be Web, App or Store.
- Customer and product keys must exist in their master datasets.
- Remove extra exact duplicate order rows while preserving legitimate product lines.
- Identify duplicate master keys, orphan payments and deliveries, invalid delivery chronology and unusually high payments.

| Order quality check | Affected rows |
|---|---:|
| Missing required key | 1 |
| Invalid quantity | 2 |
| Invalid unit price | 0 |
| Invalid discount | 2 |
| Malformed date | 1 |
| Unexpected channel | 1 |
| Unmatched product key | 1 |
| Extra exact duplicate | 1 |

A row may fail multiple rules, so these counts must not be summed to obtain the rejected count.

**Reported result:** 100,000 accepted order lines and 8 rejected rows out of 100,008 source rows (approximately 99.992% acceptance).

Additional checks found repeated customer and product keys, one extra exact duplicate payment, one orphan payment, one orphan delivery and one invalid delivery chronology. The 99.5th payment percentile was used as a review threshold, not an automatic rejection rule.

Deliverables: `cleaning.py`, `order_quality_counts.csv`, `rejected_orders_evidence.csv`, `advanced_quality_issues.csv` and cleaned datasets for integration.

### Phase 3 – Data Integration and Business Metrics

Load the five prepared CSV datasets from `cleaned/`. Join order lines with customers using `customer_id` and products using `product_id`. Use left joins to preserve order records. Aggregate successful payments and delivery events by `order_id` before joining to prevent event-level row multiplication.

Business calculations:

```text
Gross amount = quantity × unit_price
Discount amount = discount
Net sales = gross_amount − discount_amount
```

Payment totals are calculated from records with `payment_status = 'Success'`. Delivery summaries include delivery count and maximum delivery date.

| Report | Business purpose |
|---|---|
| daily_revenue | Daily net sales and order-line volume |
| monthly_revenue | Monthly revenue trends |
| category_sales | Product category performance |
| channel_sales | Web, App and Store sales comparison |
| customer_lifetime_spend | Customer-level spending |
| integrated_sales | Consolidated analytical order-line dataset |

All six report directories were observed with Spark `_SUCCESS` markers. The integrated dataset contained 100,000 rows and no missing customer names or product categories.

**Metric caveat:** Existing `order_count` and `total_orders` fields count order lines, not unique orders. Use `countDistinct(order_id)` where unique orders are intended. Order-level payment and delivery summaries repeat across product lines; do not sum them directly at line grain.

### Phase 4 – Window Functions and Parquet Storage

- Aggregate product sales and rank products within each category to obtain the top 10.
- Aggregate customer spending and rank customers within each city to obtain the top 10.
- Calculate daily revenue and cumulative running revenue using an ordered Window from `unboundedPreceding` to `currentRow`.
- Select the latest order row per customer using `row_number()` ordered by descending order date and order ID.
- Resolve duplicate city headers by renaming inferred columns to `order_city` and `customer_city`.
- Derive `order_month` in `yyyy-MM` format and write curated data as partitioned Parquet.
- Read the Parquet output back and validate record count and schema.

| Analytical output | Observed rows in final workflow |
|---|---:|
| Top products by category | 50 |
| Top customers by city | 60 |
| Running daily revenue | 365 |
| Latest order row per customer | 5,000 |
| Curated Parquet | 100,000 |

Record-count and schema validation were reported as passed. The latest-order report selects one line per customer; a full latest-order total would require order-level aggregation first.

### Phase 5 – Performance, Reconciliation and Final Validation

- Inspect Spark logical and physical execution plans using `explain()`.
- Compare Sort-Merge Join and Broadcast Hash Join.
- Investigate row multiplication caused by duplicate customer keys.
- Deduplicate customer data before the corrected join.
- Handle malformed dates using tolerant date parsing.
- Compare Parquet file counts before and after repartitioning/coalescing.
- Reconcile source and integrated net sales.
- Validate the final partitioned Parquet output by reading it back.

## 9. Project Results

| Validation metric | Observed result |
|---|---:|
| Raw order lines | 100,008 |
| Accepted order lines | 100,000 |
| Rejected order lines | 8 |
| Distinct accepted orders | 50,000 |
| Integrated rows | 100,000 |
| Saved Parquet rows | 100,000 |
| Missing customer/product matches | 0 / 0 |
| Source sales | 699,796,636.34 |
| Integrated sales | 699,796,636.34 |
| Sales reconciliation difference | 0.00 |
| Cleaned payment records | 49,850 |
| Distinct orders with payments | 49,800 |
| Orders without payment records | 200 |
| Orders with multiple payment records | 50 |

The final reconciliation showed matching source and integrated sales totals. Member 5 additionally reported 400 missing payment summaries and 200 missing delivery summaries at the reported check grain; these must not be confused with distinct-order counts.

### Performance Experiments

| Experiment | Observed result |
|---|---:|
| Initial raw orders | 100,008 |
| Rows after initial customer join | 100,030 |
| Extra rows from duplicate keys | 22 |
| Rows after corrected customer join | 100,008 |
| Sort-Merge Join | 1.374 seconds |
| Broadcast Join | 1.697 seconds |
| Parquet files before optimization | 20 |
| Parquet files after optimization | 2 |

The file-count experiment showed a 90% reduction in file count. The join timings are single experimental observations, not proof that one strategy is universally faster. The file-count experiment is separate from the final monthly partition count.

## 10. Project Structure

The following is a suggested consolidated layout based on documented file names and output paths. Actual paths may differ between member packages.

```text
QuickCart_PySpark_Hackathon/
├── data/
│   ├── orders.csv
│   ├── customers.csv
│   ├── products.csv
│   ├── payments.csv
│   └── deliveries.csv
├── cleaned/
│   ├── clean_orders.csv
│   ├── clean_customers.csv
│   ├── clean_products.csv
│   ├── clean_payments.csv
│   └── clean_deliveries.csv
├── generate_data.py
├── ingestion.py
├── cleaning.py
├── src/
│   ├── integration_metrics.py
│   └── member4_window_storage.py
├── reports/
│   ├── ingestion_summary.csv
│   ├── null_counts.csv
│   ├── order_quality_counts.csv
│   ├── rejected_orders_evidence.csv
│   ├── advanced_quality_issues.csv
│   ├── daily_revenue/
│   ├── monthly_revenue/
│   ├── category_sales/
│   ├── channel_sales/
│   ├── customer_lifetime_spend/
│   ├── integrated_sales/
│   ├── member4/top10_products_by_category/
│   ├── top_customers_by_city/
│   ├── running_daily_revenue/
│   ├── latest_order_per_customer/
│   └── curated_sales_parquet/
├── QuickCart_PySpark_Hackathon_Complete_Documentation.docx
└── README.md
```

Include the Member 5 validation notebook and supporting files in the final repository; its exact filename is not specified in the documentation.

## 11. Installation and Execution

### Prerequisites

- Python and Java versions compatible with the installed PySpark release.
- Apache PySpark.
- Google Colab or a configured local Spark environment.
- All team source scripts, datasets and notebooks.

Install PySpark:

```bash
python -m pip install pyspark
```

### Step 1 – Generate and ingest data

In Google Colab, upload the supplied `QuickCart_Role1.zip` using the Files panel.

```python
%pip install -q pyspark
!unzip -o /content/QuickCart_Role1.zip -d /content
%cd /content/QuickCart_Role1
!python generate_data.py --data-dir data
!python ingestion.py --data-dir data --report-dir reports
```

Generation is optional if the supplied CSVs are already available.

### Step 2 – Clean and validate data

Run the Member 2 `cleaning.py` implementation according to its supplied configuration. Inspect accepted and rejected records and ensure the five prepared CSVs are available in `cleaned/` before integration. The exact cleaning command-line interface is not specified in the report.

### Step 3 – Integrate data and generate reports

From the consolidated project root:

```bash
python src/integration_metrics.py
```

### Step 4 – Run Window analytics and Parquet storage

```bash
python src/member4_window_storage.py
```

### Step 5 – Final validation

Execute the Member 5 notebook in Google Colab in cell order. Inspect execution plans, reconciliation totals, analytical outputs and Parquet read-back results.

Spark CSV outputs may contain multiple `part-*.csv` files and a `_SUCCESS` marker. Read the output directory as a dataset rather than assuming it contains a single CSV file.

## 12. Challenges and Resolutions

| Challenge | Resolution |
|---|---|
| Generating consistent large datasets | Seeded synthetic data generator and common schema contract |
| Malformed numeric values | Explicit schemas and permissive parsing |
| Missing and invalid records | Business-rule validation and rejection evidence |
| Duplicate master keys | Investigate and deduplicate before joins |
| Multiple payment/delivery events | Aggregate events by order ID before integration |
| Invalid dates | Tolerant date parsing and null handling |
| Duplicate city headers | Rename order and customer city fields |
| Global Window warning | Aggregate daily data before cumulative calculation; monitor scalability |
| Excessive output files | Repartition/coalesce in storage experiment |
| Missing payment coverage | Retain affected orders and flag reconciliation exceptions |

## 13. Business Applications

QuickCart demonstrates how an e-commerce organization can monitor revenue trends, identify high-performing products, compare sales channels, analyze customer spending, investigate payment exceptions and prepare curated datasets for downstream reporting.

## 14. Learning Outcomes

The team gained practical experience in synthetic data generation, Spark schema management, distributed transformations, data-quality rules, join cardinality, business metric calculations, Window functions, columnar storage, execution-plan analysis, reconciliation and collaborative data engineering workflows.

## 15. Execution Status and Pending Improvements

- Member 1 source generation and structural checks were completed; standalone PySpark ingestion execution and screenshots were not verified in the preparation environment.
- Member 2 quality counts were calculated from source CSVs; standalone cleansing script runtime verification remains documented as pending.
- Members 3 and 4 report successful Spark output generation and validation. Member 5 reports successful final reconciliation and Parquet read-back.
- Correct unique-order metrics using `countDistinct(order_id)` and regenerate affected reports.
- Confirm the discount definition against the original hackathon specification, which was unavailable during preparation.
- Retain and investigate missing payment/delivery summaries and multiple payment records. Missing payment records must not be classified as successful payments.
- Confirm the exact monthly partition count from the final notebook.
- Standardize city column names at the integration stage and consider explicit schemas for downstream reads.
- Repeat performance experiments under consistent conditions before drawing general conclusions.

## 16. Future Enhancements

Potential extensions include incremental ingestion, automated quality testing, orchestration, cloud object storage, monitoring dashboards and automated reconciliation alerts. These are proposed improvements, not completed project features.

## 17. Submission Checklist

- Raw and cleaned CSV datasets.
- All five members' source scripts and notebooks.
- Quality and rejected-record reports.
- Integrated sales and business analytics outputs.
- Window analytics reports and partitioned Parquet dataset.
- Performance and reconciliation evidence.
- Consolidated project documentation with screenshots.
- README.md.

## 18. Conclusion

QuickCart demonstrates a complete data engineering workflow using PySpark, from raw e-commerce data preparation to integrated business analytics and curated storage. The documented final workflow retained 100,000 integrated order lines in Parquet and reconciled source and integrated sales with a difference of 0.00. Outstanding runtime checks and business-rule exceptions are explicitly recorded to support accurate handover and further improvement.

---

**Developed by the QuickCart Team – HCL Day 5 PySpark Hackathon.**

Source: QuickCart_PySpark_Hackathon_Complete_Documentation.docx (37 pages). Results are taken from the team documentation; this README does not independently execute or verify the project code.
