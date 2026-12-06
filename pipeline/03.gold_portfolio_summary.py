
# ============================================================
# 1. GOLD PORTFOLIO SUMMARY
# ============================================================

from pyspark.sql import functions as F
from pyspark import pipelines as dp


@dp.materialized_view(name="gold_portfolio_summary")
def gold_portfolio_summary():

    df = spark.read.table("silver_loans")

    # Create disbursement month
    df = df.withColumn(
        "disbursement_month",
        F.trunc(F.col("disbursement_date"), "month")
    )

    # Group by month, branch and loan type
    result = df.groupBy(
        "disbursement_month",
        "branch_id",
        "branch_name",
        "loan_type"
    ).agg(

        F.count("*").alias("total_loans"),

        F.sum("loan_amount").alias("total_disbursed_amount"),

        F.sum("emi_amount").alias("total_monthly_emi"),

        F.sum(
            F.when(F.col("loan_status") == "ACTIVE", 1).otherwise(0)
        ).alias("active_loans"),

        F.sum(
            F.when(F.col("loan_status") == "CLOSED", 1).otherwise(0)
        ).alias("closed_loans"),

        F.sum(
            F.when(F.col("loan_status") == "DEFAULTED", 1).otherwise(0)
        ).alias("defaulted_loans"),

        F.avg("interest_rate").alias("avg_interest_rate")
    )

    return result
