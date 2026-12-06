# ============================================================
# SILVER LAYER - LOAN PORTFOLIO & REPAYMENT RISK ANALYTICS
# ============================================================

from pyspark import pipelines as dp

from pyspark.sql import functions as F
from pyspark.sql.window import Window


# ------------------------------------------------------------
# 1. SHARED HELPER FUNCTIONS
# ------------------------------------------------------------

# Function 1: Remove leading and trailing spaces
def clean_text(df, columns):
    for column_name in columns:
        df = df.withColumn(
            column_name,
            F.trim(F.col(column_name))
        )
    return df


# Function 2: Safely convert text into a date
def to_date_safe(df, column_name):
    return df.withColumn(
        column_name,
        F.to_date(F.col(column_name), "yyyy-MM-dd")
    )


# Function 3: Safely convert text into a timestamp
def to_timestamp_safe(df, column_name):
    return df.withColumn(
        column_name,
        F.expr(f"try_cast(`{column_name}` AS TIMESTAMP)")
    )


# Function 4: Safely convert text into a number
def to_number_safe(df, column_name, data_type):
    return df.withColumn(
        column_name,
        F.expr(f"try_cast(`{column_name}` AS {data_type})")
    )


# Function 5: Apply validation rules and generate rejection reasons
def add_validation(df, rules):

    reason_columns = [
        F.when(condition, F.lit(reason))
        for reason, condition in rules
    ]

    df = df.withColumn(
        "validation_reason",
        F.concat_ws(";", *reason_columns)
    )

    df = df.withColumn(
        "record_status",
        F.when(
            F.col("validation_reason") == "",
            F.lit("VALID")
        ).otherwise(F.lit("REJECTED"))
    )

    return df


# Function 6: Identify duplicate business keys
# Every occurrence of a duplicate key will be rejected.
def add_duplicate_rule(df, key_column):

    window_spec = Window.partitionBy(key_column)

    df = df.withColumn(
        "duplicate_count",
        F.when(
            F.col(key_column).isNotNull()
            & (F.trim(F.col(key_column)) != ""),
            F.count(F.lit(1)).over(window_spec)
        ).otherwise(F.lit(0))
    )

    return df


# Function 7: Add rejection timestamp
def add_rejection_metadata(df):

    return df.withColumn(
        "rejected_timestamp",
        F.current_timestamp()
    )


# ============================================================
# 2. CUSTOMERS - SILVER LAYER
# ============================================================

@dp.materialized_view(name="silver_customers_validated")
def silver_customers_validated():

    df = spark.read.table("bronze_customers")

    # Clean text columns
    df = clean_text(
        df,
        [
            "customer_id",
            "customer_name",
            "gender",
            "city",
            "employment_type"
        ]
    )

    # Standardize text values
    df = df.withColumn(
        "customer_name", F.initcap(F.col("customer_name"))
    )

    df = df.withColumn(
        "city", F.initcap(F.col("city"))
    )

    df = df.withColumn(
        "gender", F.upper(F.col("gender"))
    )

    df = df.withColumn(
        "employment_type", F.upper(F.col("employment_type"))
    )

    # Convert dates and numeric columns
    df = to_date_safe(df, "date_of_birth")
    df = to_date_safe(df, "registration_date")

    df = to_number_safe(df, "monthly_income", "DOUBLE")
    df = to_number_safe(df, "credit_score", "INT")

    # Identify duplicate customer IDs
    df = add_duplicate_rule(df, "customer_id")

    # Customer validation rules
    rules = [
        ("MISSING_CUSTOMER_ID",
         F.col("customer_id").isNull() | (F.col("customer_id") == "")),

        ("MISSING_CUSTOMER_NAME",
         F.col("customer_name").isNull() | (F.col("customer_name") == "")),

        ("INVALID_GENDER",
         ~F.col("gender").isin("MALE", "FEMALE", "OTHER")
         | F.col("gender").isNull()),

        ("INVALID_DATE_OF_BIRTH",
         F.col("date_of_birth").isNull()
         | (F.col("date_of_birth") > F.current_date())),

        ("INVALID_EMPLOYMENT_TYPE",
         ~F.col("employment_type").isin(
             "SALARIED", "SELF_EMPLOYED", "BUSINESS", "RETIRED"
         ) | F.col("employment_type").isNull()),

        ("INVALID_MONTHLY_INCOME",
         F.col("monthly_income").isNull()
         | (F.col("monthly_income") < 0)),

        ("INVALID_CREDIT_SCORE",
         F.col("credit_score").isNull()
         | ~F.col("credit_score").between(300, 900)),

        ("INVALID_REGISTRATION_DATE",
         F.col("registration_date").isNull()),

        ("DUPLICATE_CUSTOMER_ID",
         F.col("duplicate_count") > 1)
    ]

    return add_validation(df, rules)


@dp.materialized_view(name="silver_customers")
def silver_customers():

    df = spark.read.table("silver_customers_validated")

    return df.filter(F.col("record_status") == "VALID")


@dp.materialized_view(name="silver_customers_rejected")
def silver_customers_rejected():

    df = spark.read.table("silver_customers_validated")

    df = df.filter(F.col("record_status") == "REJECTED")

    return add_rejection_metadata(df)


# ============================================================
# 3. LOANS - SILVER LAYER
# ============================================================

@dp.materialized_view(name="silver_loans_validated")
def silver_loans_validated():

    df = spark.read.table("bronze_loans")

    # Clean text columns
    df = clean_text(
        df,
        [
            "loan_id",
            "customer_id",
            "branch_id",
            "branch_name",
            "loan_type",
            "loan_status"
        ]
    )

    # Standardize text values
    df = df.withColumn(
        "branch_name", F.initcap(F.col("branch_name"))
    )

    df = df.withColumn(
        "loan_type", F.upper(F.col("loan_type"))
    )

    df = df.withColumn(
        "loan_status", F.upper(F.col("loan_status"))
    )

    # Convert date and numeric columns
    df = to_date_safe(df, "disbursement_date")

    df = to_number_safe(df, "loan_amount", "DOUBLE")
    df = to_number_safe(df, "interest_rate", "DOUBLE")
    df = to_number_safe(df, "tenure_months", "INT")
    df = to_number_safe(df, "emi_amount", "DOUBLE")

    # Identify duplicate loan IDs
    df = add_duplicate_rule(df, "loan_id")

    # Loan validation rules
    rules = [
        ("MISSING_LOAN_ID",
         F.col("loan_id").isNull() | (F.col("loan_id") == "")),

        ("MISSING_CUSTOMER_ID",
         F.col("customer_id").isNull() | (F.col("customer_id") == "")),

        ("MISSING_BRANCH_ID",
         F.col("branch_id").isNull() | (F.col("branch_id") == "")),

        ("INVALID_LOAN_TYPE",
         ~F.col("loan_type").isin(
             "HOME", "PERSONAL", "AUTO", "EDUCATION", "BUSINESS"
         ) | F.col("loan_type").isNull()),

        ("INVALID_LOAN_AMOUNT",
         F.col("loan_amount").isNull() | (F.col("loan_amount") <= 0)),

        ("INVALID_INTEREST_RATE",
         F.col("interest_rate").isNull()
         | ~F.col("interest_rate").between(1, 40)),

        ("INVALID_TENURE",
         F.col("tenure_months").isNull()
         | (F.col("tenure_months") <= 0)),

        ("INVALID_EMI_AMOUNT",
         F.col("emi_amount").isNull() | (F.col("emi_amount") <= 0)),

        ("INVALID_DISBURSEMENT_DATE",
         F.col("disbursement_date").isNull()),

        ("INVALID_LOAN_STATUS",
         ~F.col("loan_status").isin(
             "ACTIVE", "CLOSED", "DEFAULTED"
         ) | F.col("loan_status").isNull()),

        ("DUPLICATE_LOAN_ID",
         F.col("duplicate_count") > 1)
    ]

    return add_validation(df, rules)


@dp.materialized_view(name="silver_loans")
def silver_loans():

    df = spark.read.table("silver_loans_validated")

    return df.filter(F.col("record_status") == "VALID")


@dp.materialized_view(name="silver_loans_rejected")
def silver_loans_rejected():

    df = spark.read.table("silver_loans_validated")

    df = df.filter(F.col("record_status") == "REJECTED")

    return add_rejection_metadata(df)


# ============================================================
# 4. REPAYMENTS - SILVER LAYER
# ============================================================

@dp.materialized_view(name="silver_repayments_validated")
def silver_repayments_validated():

    df = spark.read.table("bronze_repayments")

    # Clean text columns
    df = clean_text(
        df,
        [
            "repayment_id",
            "loan_id",
            "payment_mode",
            "repayment_status"
        ]
    )

    # Standardize text values
    df = df.withColumn(
        "payment_mode", F.upper(F.col("payment_mode"))
    )

    df = df.withColumn(
        "repayment_status", F.upper(F.col("repayment_status"))
    )

    # Convert dates and numeric columns
    df = to_date_safe(df, "due_date")
    df = to_date_safe(df, "payment_date")

    df = to_number_safe(df, "emi_number", "INT")
    df = to_number_safe(df, "emi_amount", "DOUBLE")
    df = to_number_safe(df, "amount_paid", "DOUBLE")

    # Identify duplicate repayment IDs
    df = add_duplicate_rule(df, "repayment_id")

    # Conditions for checking repayment status against dates and amounts
    valid_paid = (
        (F.col("repayment_status") == "PAID")
        & F.col("payment_date").isNotNull()
        & (F.col("payment_date") <= F.col("due_date"))
        & (F.col("amount_paid") == F.col("emi_amount"))
    )

    valid_late = (
        (F.col("repayment_status") == "LATE")
        & F.col("payment_date").isNotNull()
        & (F.col("payment_date") > F.col("due_date"))
        & (F.col("amount_paid") == F.col("emi_amount"))
    )

    valid_partial = (
        (F.col("repayment_status") == "PARTIAL")
        & F.col("payment_date").isNotNull()
        & (F.col("amount_paid") > 0)
        & (F.col("amount_paid") < F.col("emi_amount"))
    )

    valid_overdue = (
        (F.col("repayment_status") == "OVERDUE")
        & F.col("payment_date").isNull()
        & (F.col("amount_paid") == 0)
    )

    status_is_valid = (
        F.coalesce(valid_paid, F.lit(False))
        | F.coalesce(valid_late, F.lit(False))
        | F.coalesce(valid_partial, F.lit(False))
        | F.coalesce(valid_overdue, F.lit(False))
    )

    # Repayment validation rules
    rules = [
        ("MISSING_REPAYMENT_ID",
         F.col("repayment_id").isNull()
         | (F.col("repayment_id") == "")),

        ("MISSING_LOAN_ID",
         F.col("loan_id").isNull() | (F.col("loan_id") == "")),

        ("INVALID_EMI_NUMBER",
         F.col("emi_number").isNull() | (F.col("emi_number") <= 0)),

        ("INVALID_DUE_DATE",
         F.col("due_date").isNull()),

        ("INVALID_EMI_AMOUNT",
         F.col("emi_amount").isNull() | (F.col("emi_amount") <= 0)),

        ("INVALID_PAID_AMOUNT",
         F.col("amount_paid").isNull() | (F.col("amount_paid") < 0)),

        ("AMOUNT_EXCEEDS_EMI",
         F.col("amount_paid") > F.col("emi_amount")),

        ("INVALID_REPAYMENT_STATUS",
         ~F.col("repayment_status").isin(
             "PAID", "LATE", "PARTIAL", "OVERDUE"
         ) | F.col("repayment_status").isNull()),

        ("REPAYMENT_STATUS_MISMATCH",
         ~status_is_valid),

        ("DUPLICATE_REPAYMENT_ID",
         F.col("duplicate_count") > 1)
    ]

    return add_validation(df, rules)


@dp.materialized_view(name="silver_repayments")
def silver_repayments():

    df = spark.read.table("silver_repayments_validated")

    return df.filter(F.col("record_status") == "VALID")


@dp.materialized_view(name="silver_repayments_rejected")
def silver_repayments_rejected():

    df = spark.read.table("silver_repayments_validated")

    df = df.filter(F.col("record_status") == "REJECTED")

    return add_rejection_metadata(df)


# ============================================================
# 5. COLLECTIONS - SILVER LAYER
# ============================================================

@dp.materialized_view(name="silver_collections_validated")
def silver_collections_validated():

    df = spark.read.table("bronze_collections")

    # Clean text columns
    df = clean_text(
        df,
        [
            "collection_id",
            "loan_id",
            "contact_channel",
            "agent_id",
            "contact_outcome"
        ]
    )

    # Standardize text values
    df = df.withColumn(
        "contact_channel", F.upper(F.col("contact_channel"))
    )

    df = df.withColumn(
        "agent_id", F.upper(F.col("agent_id"))
    )

    df = df.withColumn(
        "contact_outcome", F.upper(F.col("contact_outcome"))
    )

    # Convert contact date
    df = to_date_safe(df, "contact_date")

    # Identify duplicate collection IDs
    df = add_duplicate_rule(df, "collection_id")

    # Collection validation rules
    rules = [
        ("MISSING_COLLECTION_ID",
         F.col("collection_id").isNull()
         | (F.col("collection_id") == "")),

        ("MISSING_LOAN_ID",
         F.col("loan_id").isNull() | (F.col("loan_id") == "")),

        ("INVALID_CONTACT_DATE",
         F.col("contact_date").isNull()
         | (F.col("contact_date") > F.current_date())),

        ("INVALID_CONTACT_CHANNEL",
         ~F.col("contact_channel").isin(
             "CALL", "SMS", "EMAIL", "VISIT"
         ) | F.col("contact_channel").isNull()),

        ("MISSING_AGENT_ID",
         F.col("agent_id").isNull() | (F.col("agent_id") == "")),

        ("INVALID_CONTACT_OUTCOME",
         ~F.col("contact_outcome").isin(
             "PAID",
             "PROMISE_TO_PAY",
             "NO_RESPONSE",
             "DISPUTE",
             "WRONG_NUMBER"
         ) | F.col("contact_outcome").isNull()),

        ("DUPLICATE_COLLECTION_ID",
         F.col("duplicate_count") > 1)
    ]

    return add_validation(df, rules)


@dp.materialized_view(name="silver_collections")
def silver_collections():

    df = spark.read.table("silver_collections_validated")

    return df.filter(F.col("record_status") == "VALID")


@dp.materialized_view(name="silver_collections_rejected")
def silver_collections_rejected():

    df = spark.read.table("silver_collections_validated")

    df = df.filter(F.col("record_status") == "REJECTED")

    return add_rejection_metadata(df)


# ============================================================
# END OF SILVER LAYER
# ============================================================