from pyspark.sql import DataFrame
import pyspark.sql.functions as F


class UserTransform:
    @staticmethod
    def transform(df: DataFrame) -> DataFrame:
        try:
            df = df.select(
                F.col("user_id").cast("string"),
                F.col("name").cast("string"),
                F.col("email").cast("string"),
                F.col("gender").cast("string"),
                F.col("city").cast("string"),
                F.to_date("signup_date").alias("signup_date"),
                F.col("source_file_path").cast("string"),
                F.col("run_id").cast("string").alias("bronze_run_id"),
                F.col("batch_id").cast("string").alias("bronze_batch_id"),
            )
            return df
        except Exception as e:
            raise ValueError(e)

    def validate(df: DataFrame) -> tuple[DataFrame, DataFrame]:
        validated = df.withColumn(
            "is_valid",
            F.col("user_id").isNull()
            & F.col("name").isNull()
            & F.col("email").isNull()
            & F.col("city").isNull()
            & F.col("signup_date").isNull()
            & F.col("source_file_path").isNull()
            & F.col("bronze_run_id").isNull()
            & F.col("bronze_batch_id").isNull(),
        )
        valid_df = validated.filter("is_valid").drop("is_valid")
        invalid_df = validated.filter("NOT is_valid").drop("is_valid")

        if invalid_df.count() > 0:
            raise ValueError("Validation failed in users.")

        return valid_df, invalid_df
