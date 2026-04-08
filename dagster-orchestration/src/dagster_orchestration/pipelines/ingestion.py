from pyspark.sql import DataFrame
import pyspark.sql.functions as F
from dagster_orchestration.spark import local_spark_resource


spark = local_spark_resource()


def read_csv(path: str) -> DataFrame:
    return spark.read.csv(path, header=True, inferSchema=True)


def write_to_bronze(df: DataFrame, table_name: str, table_save_path: str) -> DataFrame:
    df.write.format("delta").option("path", table_save_path).mode("append").saveAsTable(
        table_name
    )
    return df


def add_ingestion_metadata(df: DataFrame, source_file_path, run_id, table_name):
    df = (
        df.withColumn("ingestion_timestamp", F.current_timestamp())
        .withColumn("source_file_path", F.lit(source_file_path))
        .withColumn("run_id", F.lit(run_id))
        .withColumn(
            "batch_id",
            F.concat_ws("_", F.current_date().cast("string"), F.lit(table_name)),
        )
    )

    return df
