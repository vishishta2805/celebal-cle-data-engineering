
from pyspark.sql.functions import (
    col,
    count,
    sum as spark_sum,
    min,
    max,
    avg
)


# 1. Dataset overview

def dataset_overview(datasets):

    for name, df in datasets.items():

        print(f"\nDataset: {name}")
        print(f"Rows: {df.count()}")
        print(f"Columns: {len(df.columns)}")
        print(f"Column names: {df.columns}")


# 2. Null value checks

def check_nulls(datasets):

    for name, df in datasets.items():

        print(f"\nNull values in {name}:")

        null_columns = []

        for c in df.columns:

            null_count = spark_sum(
                col(c).isNull().cast("int")
            ).alias(c)

            null_columns.append(null_count)

        null_counts = df.select(null_columns)
        null_counts.show()


# 3. Primary key duplicate checks

def check_duplicates(datasets):

    primary_keys = {
        "customers": ["customer_id"],
        "orders": ["order_id"],
        "order_items": ["order_id", "order_item_id"],
        "products": ["product_id"],
        "payments": ["order_id", "payment_sequential"],
        "sellers": ["seller_id"],
        "reviews": ["review_id"],
        "category_translation": ["product_category_name"]
    }

    for name, keys in primary_keys.items():

        df = datasets[name]

        print(f"\nChecking duplicates in {name}")

        duplicate_count = (
            df.groupBy(keys)
            .count()
            .filter(col("count") > 1)
            .count()
        )

        print("Duplicate key groups:", duplicate_count)


# 4. Detailed review duplicate investigation

def investigate_review_duplicates(datasets):

    reviews_df = datasets["reviews"]

    duplicate_reviews = (
        reviews_df
        .groupBy("review_id")
        .count()
        .filter(col("count") > 1)
        .orderBy(col("count").desc())
    )

    duplicate_reviews.show(20, truncate=False)

    # Investigate a particular review ID
    reviews_df.filter(
        col("review_id") == "4d0e6dd087008d1f992d25ef6e1f619f"
    ).show(truncate=False)

    # Check duplicate order IDs
    (
        reviews_df
        .groupBy("order_id")
        .count()
        .filter(col("count") > 1)
        .orderBy(col("count").desc())
        .show(20, truncate=False)
    )

    print("Total rows:", reviews_df.count())

    print(
        "Unique rows:",
        reviews_df.dropDuplicates().count()
    )

    # Investigate a particular order ID
    reviews_df.filter(
        col("order_id") == "df56136b8031ecd28e200bb18e6ddb2e"
    ).show(truncate=False)

    # Review ID statistics
    review_id_stats = (
        reviews_df
        .groupBy("review_id")
        .agg(count("*").alias("record_count"))
    )

    review_id_stats.filter(
        col("record_count") > 1
    ).agg(
        count("*").alias("duplicate_id_groups"),
        spark_sum("record_count").alias("rows_in_duplicate_groups"),
        spark_sum(col("record_count") - 1).alias("extra_occurrences")
    ).show()

    # Duplicate review ID + order ID combinations
    duplicate_review_combinations = (
        reviews_df
        .groupBy("review_id", "order_id")
        .count()
        .filter(col("count") > 1)
    )

    print(
        "Duplicate review_id + order_id combinations:",
        duplicate_review_combinations.count()
    )


# 5. Schema checks

def check_schemas(datasets):

    for name, df in datasets.items():

        print(f"\nSchema of {name}:")
        df.printSchema()


# 6. Statistical checks

def check_statistics(datasets):

    order_items_df = datasets["order_items"]
    payments_df = datasets["payments"]
    reviews_df = datasets["reviews"]

    print("\nOrder item price statistics:")

    order_items_df.select(
        min("price").alias("minimum_price"),
        max("price").alias("maximum_price"),
        avg("price").alias("average_price")
    ).show()

    print("\nPayment statistics:")

    payments_df.select(
        min("payment_value").alias("minimum_payment"),
        max("payment_value").alias("maximum_payment"),
        avg("payment_value").alias("average_payment")
    ).show()

    print("\nReview score statistics:")

    reviews_df.select(
        min("review_score").alias("minimum_score"),
        max("review_score").alias("maximum_score"),
        avg("review_score").alias("average_score")
    ).show()


# 7. Negative and zero value checks

def check_invalid_values(datasets):

    order_items_df = datasets["order_items"]
    payments_df = datasets["payments"]
    products_df = datasets["products"]

    print("\nChecking invalid values:")

    print(
        "Negative prices:",
        order_items_df.filter(col("price") < 0).count()
    )

    print(
        "Negative freight values:",
        order_items_df.filter(col("freight_value") < 0).count()
    )

    print(
        "Zero payment records:",
        payments_df.filter(col("payment_value") == 0).count()
    )

    print(
        "Negative payment records:",
        payments_df.filter(col("payment_value") < 0).count()
    )

    print(
        "Negative product weights:",
        products_df.filter(col("product_weight_g") < 0).count()
    )


# 8. Zero payment investigation

def investigate_zero_payments(datasets):

    payments_df = datasets["payments"]
    orders_df = datasets["orders"]

    zero_payment_records = payments_df.filter(
        col("payment_value") == 0
    )

    print("\nZero payment records:")
    zero_payment_records.show(truncate=False)

    print("\nPayment types:")
    zero_payment_records.groupBy(
        "payment_type"
    ).count().show()

    zero_order_ids = zero_payment_records.select(
        "order_id"
    ).distinct()

    related_payments = payments_df.join(
        zero_order_ids,
        on="order_id",
        how="inner"
    )

    print("\nRelated payments:")
    related_payments.orderBy(
        "order_id",
        "payment_sequential"
    ).show(truncate=False)

    order_payment_totals = (
        related_payments
        .groupBy("order_id")
        .agg(
            spark_sum("payment_value").alias("total_payment")
        )
    )

    print("\nTotal payment per order:")
    order_payment_totals.orderBy("order_id").show(truncate=False)

    zero_order_status = order_payment_totals.join(
        orders_df.select("order_id", "order_status"),
        on="order_id",
        how="left"
    )

    print("\nZero payment order status:")
    zero_order_status.orderBy("order_id").show(truncate=False)


# 9. Order status and missing date checks

def check_order_dates(datasets):

    orders_df = datasets["orders"]

    orders_df.groupBy("order_status").agg(

        count("*").alias("total_orders"),

        count(
            col("order_approved_at")
        ).alias("approved_orders"),

        count(
            col("order_delivered_carrier_date")
        ).alias("carrier_orders"),

        count(
            col("order_delivered_customer_date")
        ).alias("delivered_orders")

    ).show(truncate=False)

    delivered_missing_dates = orders_df.filter(
        (col("order_status") == "delivered") &
        (
            col("order_delivered_customer_date").isNull() |
            col("order_delivered_carrier_date").isNull() |
            col("order_approved_at").isNull()
        )
    )

    print("\nDelivered orders with missing dates:")
    delivered_missing_dates.show(truncate=False)
