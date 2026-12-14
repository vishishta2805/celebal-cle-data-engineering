
def load_datasets(spark):
    data_path = "data/raw/"

    customers_df = spark.read.option("header", True).option("inferSchema", True).csv(data_path + "olist_customers_dataset.csv")

    orders_df = spark.read.option("header", True).option("inferSchema", True).csv(data_path + "olist_orders_dataset.csv")

    order_items_df = spark.read.option("header", True).option("inferSchema", True).csv(data_path + "olist_order_items_dataset.csv")

    products_df = spark.read.option("header", True).option("inferSchema", True).csv(data_path + "olist_products_dataset.csv")

    payments_df = spark.read.option("header", True).option("inferSchema", True).csv(data_path + "olist_order_payments_dataset.csv")

    sellers_df = spark.read.option("header", True).option("inferSchema", True).csv(data_path + "olist_sellers_dataset.csv")

    reviews_df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .option("quote", '"')
        .option("escape", '"')
        .option("multiLine", True)
        .csv(data_path + "olist_order_reviews_dataset.csv")
    )

    geolocation_df = spark.read.option("header", True).option("inferSchema", True).csv(data_path + "olist_geolocation_dataset.csv")

    category_translation_df = spark.read.option("header", True).option("inferSchema", True).csv(data_path + "product_category_name_translation.csv")

    datasets = {
        "customers": customers_df,
        "orders": orders_df,
        "order_items": order_items_df,
        "products": products_df,
        "payments": payments_df,
        "sellers": sellers_df,
        "reviews": reviews_df,
        "geolocation": geolocation_df,
        "category_translation": category_translation_df
    }

    return datasets
