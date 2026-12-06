# ============================================================
# 3. GOLD OVERDUE AGING
# ============================================================
from pyspark.sql import functions as F
from pyspark import pipelines as dp


@dp.materialized_view(name="gold_overdue_aging")
def gold_overdue_aging():

    # Report date specified in the project document
    REPORT_DATE = "2026-06-30"

    repayments = spark.read.table("silver_repayments")
    loans = spark.read.table("silver_loans")
    customers = spark.read.table("silver_customers")

    # Consider only overdue and partially paid EMIs
    df = repayments.filter(
        F.col("repayment_status").isin("OVERDUE", "PARTIAL")
    )

    # Join with loan information
    df = df.join(
        loans.select(
            "loan_id",
            "customer_id",
            "branch_id",
            "branch_name",
            "loan_type"
        ),
        on="loan_id",
        how="left"
    )

    # Join with customer information
    df = df.join(
        customers.select(
            "customer_id",
            "credit_score"
        ),
        on="customer_id",
        how="left"
    )

    # Handle missing loan and customer information
    df = df.withColumn(
        "branch_id",
        F.coalesce(F.col("branch_id"), F.lit("UNKNOWN"))
    )

    df = df.withColumn(
        "branch_name",
        F.coalesce(F.col("branch_name"), F.lit("UNKNOWN"))
    )

    df = df.withColumn(
        "loan_type",
        F.coalesce(F.col("loan_type"), F.lit("UNKNOWN"))
    )

    # Create credit bands
    df = df.withColumn(
        "credit_band",
        F.when(F.col("credit_score").isNull(), "UNKNOWN")
         .when(F.col("credit_score") < 600, "LOW")
         .when(F.col("credit_score") <= 699, "MEDIUM")
         .otherwise("HIGH")
    )

    # Calculate unpaid EMI amount
    df = df.withColumn(
        "unpaid_amount",
        F.col("emi_amount") - F.col("amount_paid")
    )

    # Step 1: Aggregate overdue records at loan level
    loan_level = df.groupBy(
        "loan_id",
        "branch_id",
        "branch_name",
        "loan_type",
        "credit_band"
    ).agg(

        F.count("*").alias("overdue_emis"),

        F.sum("unpaid_amount").alias("overdue_amount"),

        F.min("due_date").alias("oldest_due_date")
    )

    # Calculate days past due
    loan_level = loan_level.withColumn(
        "report_date",
        F.to_date(F.lit(REPORT_DATE))
    )

    loan_level = loan_level.withColumn(
        "days_past_due",
        F.datediff(
            F.col("report_date"),
            F.col("oldest_due_date")
        )
    )

    # Create aging buckets
    loan_level = loan_level.withColumn(
        "aging_bucket",
        F.when(F.col("days_past_due") <= 30, "DPD_0_30")
         .when(F.col("days_past_due") <= 60, "DPD_31_60")
         .when(F.col("days_past_due") <= 90, "DPD_61_90")
         .otherwise("DPD_90_PLUS")
    )

    # Step 2: Group loans by aging bucket and other dimensions
    result = loan_level.groupBy(
        "branch_id",
        "branch_name",
        "loan_type",
        "credit_band",
        "aging_bucket"
    ).agg(

        F.countDistinct("loan_id").alias("overdue_loans"),

        F.sum("overdue_emis").alias("overdue_emis"),

        F.sum("overdue_amount").alias("overdue_amount"),

        F.first("report_date").alias("report_date")
    )

    return result