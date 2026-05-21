from pyspark.sql import DataFrame
import pyspark.sql.functions as F


class OrdersTransform:
    @staticmethod
    def transform(df: DataFrame) -> tuple[DataFrame, DataFrame]:
        int_df = df.select(
            F.col("order_id").cast("string"),
            F.col("user_id").cast("string"),
            F.col("order_date").cast("timestamp").alias("order_timestamp"),
            F.col("order_status").cast("string"),
            F.col("total_amount").cast("float"),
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
            F.col("order_id").isNotNull()
            & F.col("user_id").isNotNull()
            & F.col("order_timestamp").isNotNull()
            & F.col("order_status").isNotNull()
            & F.col("total_amount").isNotNull()
            & F.col("ingestion_timestamp").isNotNull()
            & F.col("source_file_path").isNotNull()
            & F.col("run_id").isNotNull()
            & F.col("batch_id").isNotNull(),
        )

        valid_df = validated.filter("is_valid").drop("is_valid")
        invalid_df = validated.filter("NOT is_valid").drop("is_valid")

        if invalid_df.count() > 0:
            raise ValueError("Data validation Failed")

        return valid_df, invalid_df
