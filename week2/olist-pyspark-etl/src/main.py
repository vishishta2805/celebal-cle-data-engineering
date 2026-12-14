
from .spark_session import create_spark_session
from .extract import load_datasets

from .validate import (
    dataset_overview,
    check_nulls,
    check_duplicates,
    investigate_review_duplicates,
    check_schemas,
    check_statistics,
    check_invalid_values,
    investigate_zero_payments,
    check_order_dates
)

from .transform import run_transformations
from .load import save_datasets


def main():

    spark = create_spark_session()

    try:
        print("\n========== ETL PIPELINE STARTED ==========\n")

        # STEP 1: EXTRACT
        print("\n========== EXTRACT ==========\n")
        datasets = load_datasets(spark)

        # STEP 2: VALIDATE
        print("\n========== VALIDATION ==========\n")
        dataset_overview(datasets)
        check_nulls(datasets)
        check_duplicates(datasets)
        check_schemas(datasets)
        check_statistics(datasets)
        check_invalid_values(datasets)
        check_order_dates(datasets)

        # Optional detailed investigations
        investigate_review_duplicates(datasets)
        investigate_zero_payments(datasets)

        # STEP 3: TRANSFORM
        print("\n========== TRANSFORMATION ==========\n")
        transformed_datasets = run_transformations(datasets)

        # STEP 4: LOAD
        print("\n========== LOADING ==========\n")
        save_datasets(transformed_datasets)

        print("\n========== ETL PIPELINE COMPLETED ==========\n")

    except Exception as e:
        print(f"\nETL Pipeline failed: {e}")
        raise

    finally:
        spark.stop()
        print("Spark session stopped.")


if __name__ == "__main__":
    main()
