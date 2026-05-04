from delta.tables import DeltaTable
from pyspark.sql import DataFrame
import pyspark.sql.functions as F
from dagster_orchestration.spark import local_spark_resource
from dataclasses import dataclass
from typing import Callable

spark = local_spark_resource()


@dataclass
class PipelineConfig:
    catalog: str
    bronze_table: str
    silver_table: str
    silver_table_storage_path: str


class TransformPipeline:
    def __init__(
        self,
        pipeline_config: PipelineConfig,
        transform_fn: Callable[[DataFrame], DataFrame],
        validate_fn: Callable[[DataFrame], tuple[DataFrame, DataFrame]] | None = None,
        merge_keys: list[str] | None = None,
    ):
        self.pipeline_config = pipeline_config
        self.transform_fn = transform_fn
        self.validate_fn = validate_fn
        self.merge_keys = merge_keys or []

        self.bronze_table = (
            f"{pipeline_config.catalog}.bronze.{pipeline_config.bronze_table}"
        )
        self.silver_table = (
            f"{pipeline_config.catalog}.silver.{pipeline_config.silver_table}"
        )

    def read_bronze_batch(self) -> DataFrame:
        return spark.read.table(self.bronze_table)

    def read_bronze_stream(self) -> DataFrame:
        return (
            spark.readStream.format("delta")
            .option("readChangeFeed", "true")
            .table(self.bronze_table)
        )

    def add_metadata(self, df: DataFrame, job_run_id: str) -> DataFrame:
        return df.withColumn("processed_at", F.current_timestamp()).withColumn(
            "silver_run_id", F.lit(job_run_id)
        )

    def process(
        self, df: DataFrame, job_run_id: str
    ) -> tuple[DataFrame, DataFrame | None]:
        df = self.transform_fn(df)

        invalid = None
        if self.validate_fn:
            df, invalid = self.validate_fn(df)

        df = self.add_metadata(df, job_run_id)
        return df, invalid

    def append_batch(self, df: DataFrame):
        (
            df.write.format("delta")
            .mode("append")
            .option("path", self.pipeline_config.silver_table_storage_path)
            .saveAsTable(self.silver_table)
        )

    def merge_batch(self, df: DataFrame, batch_id: int):
        if df.isEmpty():
            return

        merge_condition = " AND ".join(
            [f"target.{key} = source.{key}" for key in self.merge_keys]
        )

        target = DeltaTable.forName(spark, self.silver_table)

        (
            target.alias("target")
            .merge(df.alias("source"), merge_condition)
            .whenMatchedUpdateAll(
                condition="source._change_type IN ('update_postimage', 'insert')"
            )
            .whenNotMatchedInsertAll(
                condition="source._change_type IN ('insert', 'update_postimage')"
            )
            .whenMatchedDelete(condition="source._change_type = 'delete'")
            .execute()
        )

    def write_stream_with_merge(self, df: DataFrame, checkpoint_path: str):
        return (
            df.writeStream.foreachBatch(self.merge_batch)
            .option("checkpointLocation", checkpoint_path)
            .trigger(availableNow=True)
            .start()
        )
