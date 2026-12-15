
from pyspark.sql.functions import (
    col,
    year,
    count,
    sum as spark_sum
)


# 1. Order transformations

def transform_orders(datasets):

    orders_df = datasets["orders"]

    # Select required columns
    selected_orders = orders_df.select(
        "order_id",
        "customer_id",
        "order_status"
    )

    # Filter delivered and canceled orders
    delivered_df = orders_df.filter(
        col("order_status") == "delivered"
    )

    canceled_df = orders_df.filter(
        col("order_status") == "canceled"
    )

    # Extract purchase year
    updated_orders_df = orders_df.withColumn(
        "purchase_year",
        year(col("order_purchase_timestamp"))
    )

    return {
        "orders": updated_orders_df,
        "delivered": delivered_df,
        "canceled": canceled_df
    }


# 2. Customer transformations

def transform_customers(datasets):

    customers_df = datasets["customers"]

    # Drop unnecessary column
    updated_customers_df = customers_df.drop(
        "customer_zip_code_prefix"
    )

    return updated_customers_df


# 3. Order and customer join

def join_orders_customers(datasets):

    orders_df = datasets["orders"]
    customers_df = datasets["customers"]

    orders_customers_df = orders_df.join(
        customers_df,
        on="customer_id",
        how="inner"
    ).select(
        "order_id",
        "customer_unique_id",
        "order_status"
    )

    return orders_customers_df


# 4. Order status aggregation

def aggregate_orders(datasets):

    orders_df = datasets["orders"]

    order_status_summary = orders_df.groupBy(
        "order_status"
    ).agg(
        count("*").alias("total_orders")
    )

    return order_status_summary


# 5. Seller revenue aggregation

def calculate_seller_revenue(datasets):

    order_items_df = datasets["order_items"]

    seller_revenue = order_items_df.groupBy(
        "seller_id"
    ).agg(
        spark_sum("price").alias("total_product_sales")
    )

    return seller_revenue


# 6. Order item transformations

def transform_order_items(datasets):

    order_items_df = datasets["order_items"]

    highest_price_products = order_items_df.orderBy(
        col("price").desc()
    ).select(
        "product_id",
        "price",
        "seller_id"
    )

    return highest_price_products


# 7. Combine delivered and canceled orders

def combine_orders(datasets):

    orders_df = datasets["orders"]

    delivered_df = orders_df.filter(
        col("order_status") == "delivered"
    )

    canceled_df = orders_df.filter(
        col("order_status") == "canceled"
    )

    combined_df = delivered_df.unionByName(canceled_df)

    return combined_df


# 8. Execute all transformations

def run_transformations(datasets):

    print("\nRunning transformations...")

    order_results = transform_orders(datasets)

    customers_result = transform_customers(datasets)

    orders_customers = join_orders_customers(datasets)

    order_summary = aggregate_orders(datasets)

    seller_revenue = calculate_seller_revenue(datasets)

    highest_price_products = transform_order_items(datasets)

    combined_orders = combine_orders(datasets)

    print("\nOrder status summary:")
    order_summary.show()

    print("\nSeller revenue:")
    seller_revenue.show(5)

    print("\nOrders and customers:")
    orders_customers.show(5)

    return {
        "orders": order_results["orders"],
        "customers": customers_result,
        "delivered_orders": order_results["delivered"],
        "canceled_orders": order_results["canceled"],
        "orders_customers": orders_customers,
        "order_summary": order_summary,
        "seller_revenue": seller_revenue,
        "highest_price_products": highest_price_products,
        "combined_orders": combined_orders
    }
