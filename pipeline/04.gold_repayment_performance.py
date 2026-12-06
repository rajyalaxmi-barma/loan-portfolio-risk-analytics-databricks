
# ============================================================
# 2. GOLD REPAYMENT PERFORMANCE
# ============================================================
from pyspark.sql import functions as F
from pyspark import pipelines as dp

@dp.materialized_view(name="gold_repayment_performance")
def gold_repayment_performance():

    repayments = spark.read.table("silver_repayments")
    loans = spark.read.table("silver_loans")

    # Join repayments with loans
    df = repayments.join(
        loans.select(
            "loan_id",
            "branch_id",
            "branch_name",
            "loan_type"
        ),
        on="loan_id",
        how="left"
    )

    # Fill missing loan information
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

    # Create due month
    df = df.withColumn(
        "due_month",
        F.trunc(F.col("due_date"), "month")
    )

    # Group repayment records
    result = df.groupBy(
        "due_month",
        "branch_id",
        "branch_name",
        "loan_type"
    ).agg(

        F.count("*").alias("emis_due"),

        F.sum(
            F.when(F.col("repayment_status") == "PAID", 1).otherwise(0)
        ).alias("paid_on_time"),

        F.sum(
            F.when(F.col("repayment_status") == "LATE", 1).otherwise(0)
        ).alias("paid_late"),

        F.sum(
            F.when(F.col("repayment_status") == "PARTIAL", 1).otherwise(0)
        ).alias("partially_paid"),

        F.sum(
            F.when(F.col("repayment_status") == "OVERDUE", 1).otherwise(0)
        ).alias("overdue_emis"),

        F.sum("emi_amount").alias("total_emi_due"),

        F.sum("amount_paid").alias("total_collected")
    )

    # Calculate outstanding amount
    result = result.withColumn(
        "total_outstanding",
        F.col("total_emi_due") - F.col("total_collected")
    )

    # Calculate on-time rate percentage
    result = result.withColumn(
        "on_time_rate_percentage",
        F.when(
            F.col("emis_due") > 0,
            F.col("paid_on_time") / F.col("emis_due") * 100
        ).otherwise(0)
    )

    # Calculate collection efficiency percentage
    result = result.withColumn(
        "collection_efficiency_percentage",
        F.when(
            F.col("total_emi_due") > 0,
            F.col("total_collected") / F.col("total_emi_due") * 100
        ).otherwise(0)
    )

    return result