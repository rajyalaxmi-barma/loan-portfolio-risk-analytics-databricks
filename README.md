# Loan Portfolio & Repayment Risk Analytics (Databricks)

End-to-end data engineering project: an automated Medallion pipeline that cleans and validates bank loan data and delivers repayment risk analytics through an AI/BI dashboard.

**Tech stack:** Databricks · PySpark · Delta Lake · Lakeflow Spark Declarative Pipelines · Databricks Workflows · AI/BI Dashboard

---

## Business Problem

A retail bank lends through three branches (Hyderabad, Kolkata, Ahmedabad) and offers home, personal, auto, education and business loans. Customers, loans, monthly EMI repayments and collection follow-ups sit in four separate CSV files. Risk managers combine them by hand, so the bank cannot see:

- which loans have overdue EMIs, how old they are, and how much money is stuck in each aging bucket
- which branches and loan types carry the most overdue amount
- whether follow-up calls, messages and visits actually lead to payments, and which agents perform best

The data also has quality problems that make reports unreliable: duplicate records, missing IDs, invalid dates, negative or impossible amounts, amount paid above the EMI, and repayment statuses that do not match the dates and amounts.

**Goal:** a repeatable pipeline that prepares reliable records for loan risk analytics.

## Solution Overview

```
4 CSV files -> Bronze -> Silver (valid + rejected) -> Gold -> Lakeflow SDP -> Workflows -> AI/BI Dashboard
```

![Architecture](images/architecture.png)

| Layer | What it does |
|---|---|
| **Bronze** | Reads the 4 CSVs with Auto Loader, keeps every column as a raw string, adds `ingestion_timestamp` and `source_file_name` |
| **Silver** | Trims and standardizes values, converts dates and numbers safely, applies validation rules, and splits records into valid and rejected tables with reason codes |
| **Gold** | Four analytics tables for the dashboard |

For each source, Silver creates a validated staging table (all records with a status), a valid table and a rejected table. The valid and rejected tables are built from the staging table, so the logic is written once.

## Source Data (synthetic)

| File | Rows | Columns | Description |
|---|---|---|---|
| customers.csv | 610 | 9 | Customer master information |
| loans.csv | 685 | 11 | Loan accounts and terms |
| repayments.csv | 4,241 | 9 | Monthly EMI due and payment records |
| collections.csv | 507 | 6 | Collection follow-up contacts |

The data was generated for learning and contains no real customer information. Loans were disbursed from July 2025 to May 2026, and EMI records run up to 30 June 2026.

Relationships: `customers.customer_id → loans.customer_id`, `loans.loan_id → repayments.loan_id`, `loans.loan_id → collections.loan_id`.

## Data Quality Results

| Source | Bronze | Valid | Rejected |
|---|---|---|---|
| customers | 610 | 568 | 42 |
| loans | 685 | 640 | 45 |
| repayments | 4,241 | 4,162 | 79 |
| collections | 507 | 479 | 28 |

Reconciliation passed for every source: **Bronze = Valid + Rejected**. Every rejected record carries a `validation_reason` (several reasons are joined with `;`) and a `rejected_timestamp`.

The full list of rules and reason codes is in [docs/cleaning_rules.md](docs/cleaning_rules.md).

## Gold Tables

| Table | Purpose |
|---|---|
| `gold_portfolio_summary` | Loans, disbursed amount and loan status by month, branch and loan type |
| `gold_repayment_performance` | EMIs due, on-time rate and collection efficiency by month, branch and loan type |
| `gold_overdue_aging` | Overdue loans and amounts by branch, loan type, credit band and aging bucket |
| `gold_collection_performance` | Contacts and outcomes for each collection agent |

**Key metric definitions**

| Metric | Definition |
|---|---|
| On-time rate % | EMIs paid on or before the due date / EMIs due × 100 |
| Collection efficiency % | Amount collected / EMI amount due × 100 |
| Overdue amount | Unpaid part of every OVERDUE or PARTIAL EMI (`emi_amount - amount_paid`) |
| Days past due (DPD) | Report date minus the due date of the loan's oldest unpaid EMI |
| Aging bucket | DPD_0_30, DPD_31_60, DPD_61_90, DPD_90_PLUS |
| Credit band | LOW (below 600), MEDIUM (600 to 699), HIGH (700 and above), UNKNOWN |
| Resolution rate % | Contacts with outcome PAID / total contacts × 100 |

The report date is fixed at 30 June 2026.

## Pipeline

![Pipeline graph](screenshots/pipeline%20graph.png)

## Orchestration

`banking_analytics_workflow` has two tasks:

1. `run pipeline` runs the Lakeflow pipeline (Bronze, Silver, Gold).
2. `validate_data` runs the `banking validation` notebook, which prints the row count of every table. It runs only if the pipeline task succeeds.

![Workflow run](screenshots/workflow%20run.png)

## Dashboard

A Databricks AI/BI dashboard with three pages built on the Gold tables. Filters: month, branch, loan type, aging bucket, credit band, agent.

**Page 1: Portfolio Overview**

![Portfolio Overview](screenshots/portfolio%20overview.png)

**Page 2: Repayment Performance**

![Repayment Performance](screenshots/repayment%20performance.png)

**Page 3: Overdue Risk and Collections**

![Overdue Risk and Collections](screenshots/overdue%20risk%20and%20collections%20.png)

## Key Findings

- 640 valid loans worth about ₹82.76 crore: 601 active, 13 closed, 26 defaulted
- 4,162 EMIs due: on-time rate 73.62% (Hyderabad 76.49%, Ahmedabad 72.86%, Kolkata 70.65%)
- Collection efficiency 86.59%; outstanding amount about ₹1.81 crore
- 254 loans are overdue, and **76.55% of the overdue amount is more than 90 days past due**
- Kolkata business loans are the riskiest branch and loan type combination (about ₹46.4 lakh outstanding)
- Collection contacts: 23.38% resolution rate and 57.41% engagement rate; best agents A09 (40.82%) and A02 (39.13%), lowest A05 (8.51%)

## Repository Structure

```
loan-portfolio-risk-analytics-databricks/
├── README.md
├── data/            4 source CSV files
├── docs/            cleaning_rules.md
├── images/          architecture_flow.png
├── notebooks/       banking_validation
├── pipeline/
│   ├── 01.bronze.py
│   ├── 02.silver.py
│   ├── 03.gold_portfolio_summary.py
│   ├── 04.gold_repayment_performance.py
│   ├── 05.gold_overdue_aging.py
│   └── 06.gold_collection_performance.py
└── screenshots/     pipeline, workflow and dashboard screenshots
```

## How to Run

1. In Databricks, create catalog `banking`, schemas `default` and `banking_schema`, and volume `landing`.
2. Upload the four CSV files from `data/` to `/Volumes/banking/banking_schema/landing/`.
3. Create a Lakeflow pipeline with target `banking.default` and add the files in `pipeline/` as source files.
4. Run the pipeline and check the row counts in the Data Quality Results table above.
5. Create the AI/BI dashboard on the four Gold tables.
6. Create the job `banking_analytics_workflow` with the pipeline task, then the `banking_validation` notebook task that depends on it.

## Assumptions and Limitations

- Dates are expected in `yyyy-MM-dd` format; a value that cannot be converted becomes null and is rejected.
- Overdue age is measured at the fixed report date of 30 June 2026.
- The dataset has no outstanding principal, so risk is measured with overdue EMI amounts instead of portfolio-at-risk ratios.
- Silver does not check that a `loan_id` or `customer_id` exists in its parent table. Gold uses left joins, so EMIs of rejected loans appear under branch `UNKNOWN` and missing customers under credit band `UNKNOWN`.
- `loan_status` is used as supplied and is not recalculated from repayments.
- `avg_interest_rate` is a simple average per group, not weighted by loan amount.
- Rejected tables use `current_timestamp()`, which makes those materialized views refresh fully each run. This is fine at this data size.

## Possible Improvements

- Add assert checks to the validation notebook so the workflow fails when Bronze does not equal Valid plus Rejected
- Add referential checks between customers, loans, repayments and collections
- Schedule the workflow and add failure alerts

