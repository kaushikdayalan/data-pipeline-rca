import pyspark.sql.functions as F
from pyspark.sql.types import StructType, StructField, StringType
from dagster_orchestration.spark import local_spark_resource
from dataclasses import dataclass, asdict

spark = local_spark_resource()


@dataclass
class Incident:
    batch_id: str
    job_id: str
    error_type: str
    error: str
    stack_trace: str
    table_name: str
    column_name: str | None
    upstream_tables: str | None
    downstream_tables: str | None
    lineage: str | None


class IncidentReport:
    def __init__(self):
        self.incident_table = "data_pipeline_error.error.incident_logs"

        self.schema = StructType(
            [
                StructField("batch_id", StringType(), True),
                StructField("job_id", StringType(), True),
                StructField("error_type", StringType(), True),
                StructField("error", StringType(), True),
                StructField("stack_trace", StringType(), True),
                StructField("table_name", StringType(), True),
                StructField("column_name", StringType(), True),
                StructField("upstream_tables", StringType(), True),
                StructField("downstream_tables", StringType(), True),
                StructField("lineage", StringType(), True),
            ]
        )

    def add_incident(
        self,
        batch_id: str,
        job_id: str,
        error_type: str,
        error: str,
        stack_trace: str,
        table_name: str,
        column_name: str | None,
        upstream_tables: str | None,
        downstream_tables: str | None,
        lineage: str | None,
    ):
        incident = Incident(
            batch_id=batch_id,
            job_id=job_id,
            error_type=error_type,
            error=str(error),
            stack_trace=stack_trace,
            table_name=table_name,
            column_name=column_name,
            upstream_tables=upstream_tables,
            downstream_tables=downstream_tables,
            lineage=lineage,
        )

        self.write_incident(incident)

    def write_incident(self, incident: Incident):
        row = asdict(incident)

        df = spark.createDataFrame([row], schema=self.schema)

        df.write.format("delta").mode("append").saveAsTable(self.incident_table)


# Test

# if __name__ == "__main__":

#     test_input = [
#         {
#             "batch_id": "batch_001",
#             "job_id": "job_users_validation",
#             "error_type": "null",
#             "error": "Null values present in user_id",
#             "stack_trace": "",
#             "table_name": "users",
#             "column_name": "user_id",
#             "upstream_tables": "raw_users",
#             "downstream_tables": "clean_users",
#             "lineage": "raw_users -> users -> clean_users",
#         },
#         {
#             "batch_id": "batch_001",
#             "job_id": "job_orders_validation",
#             "error_type": "negative",
#             "error": "Amount has negative values in it.",
#             "stack_trace": "",
#             "table_name": "orders",
#             "column_name": "amount",
#             "upstream_tables": "raw_orders",
#             "downstream_tables": "clean_orders",
#             "lineage": "raw_orders -> orders -> clean_orders",
#         },
#     ]

#     incident_reporter = IncidentReport()

#     for incident in test_input:
#         incident_reporter.add_incident(
#             batch_id=incident["batch_id"],
#             job_id=incident["job_id"],
#             error_type=incident["error_type"],
#             error=incident["error"],
#             stack_trace=incident["stack_trace"],
#             table_name=incident["table_name"],
#             column_name=incident["column_name"],
#             upstream_tables=incident["upstream_tables"],
#             downstream_tables=incident["downstream_tables"],
#             lineage=incident["lineage"],
#         )

#     result_df = spark.table("data_pipeline_error.error.incident_logs")

#     result_df.show(truncate=False)

#     assert (
#         result_df.filter(
#             (F.col("batch_id") == "batch_001")
#             & (F.col("job_id") == "job_users_validation")
#             & (F.col("table_name") == "users")
#             & (F.col("column_name") == "user_id")
#             & (F.col("error_type") == "null")
#         ).count()
#         == 1
#     )

#     assert (
#         result_df.filter(
#             (F.col("batch_id") == "batch_001")
#             & (F.col("job_id") == "job_orders_validation")
#             & (F.col("table_name") == "orders")
#             & (F.col("column_name") == "amount")
#             & (F.col("error_type") == "negative")
#         ).count()
#         == 1
#     )

#     print("IncidentReport test passed.")
