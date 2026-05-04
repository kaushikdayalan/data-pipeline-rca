from pyspark.sql import DataFrame
import pyspark.sql.functions as F


class ProductTransform:
    @staticmethod
    def transform(df: DataFrame) -> tuple[DataFrame, DataFrame]:
        int_df = df.select(
            F.col("product_id").cast("string"),
            F.col("product_name").cast("string"),
            F.col("category").cast("string"),
            F.col("brand").cast("string"),
            F.col("price").cast("float"),
            F.col("rating").cast("float"),
            F.col("ingestion_timestamp").cast("timestamp"),
            F.col("source_file_path").cast("string"),
            F.col("run_id").cast("string"),
            F.col("batch_id").cast("string"),
        )

        return int_df

    @staticmethod
    def validate(df: DataFrame) -> tuple[DataFrame, DataFrame]:
        validated = df.withColumn(
            "is_valid",
            F.col("product_id").isNotNull()
            & F.col("product_name").isNotNull()
            & F.col("category").isNotNull()
            & F.col("brand").isNotNull()
            & F.col("price").isNotNull()
            & F.col("rating").isNotNull()
            & F.col("ingestion_timestamp").isNotNull()
            & F.col("source_file_path").isNotNull()
            & F.col("run_id").isNotNull()
            & F.col("batch_id").isNotNull(),
        )

        valid_df = validated.filter("is_valid").drop("is_valid")
        invalid_df = validated.filter("NOT is_valid").drop("is_valid")

        return valid_df, invalid_df
