
import os


def save_datasets(transformed_datasets):

    output_path = "data/processed/"

    # Create output directory if it doesn't exist
    os.makedirs(output_path, exist_ok=True)

    for name, df in transformed_datasets.items():

        print(f"\nSaving {name}...")

        df.write \
            .mode("overwrite") \
            .parquet(output_path + name)

        print(f"{name} saved successfully!")

    print("\nAll datasets saved successfully!")
