# import traceback


# def raise_error():
#     try:
#         x = 1 / 0
#     except Exception as e:
#         error_type = type(e).__name__
#         error_message = str(e)
#         stack_trace = traceback.format_exc()

#         print("Error type:", error_type)
#         print("Error message:", error_message)
#         print("Stack trace:")
#         print(stack_trace)


# raise_error()


from pyspark.sql.types import *
from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip
import pyspark.sql.functions as F


def local_spark_resource():
    builder = (
        SparkSession.builder.appName("dagster")
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog", "io.unitycatalog.spark.UCSingleCatalog"
        )
        .config("spark.sql.catalog.unity", "io.unitycatalog.spark.UCSingleCatalog")
        .config("spark.sql.catalog.unity.uri", "http://localhost:8080")
        .config("spark.sql.catalog.unity.token", "")
        .config("spark.sql.defaultCatalog", "unity")
        .config(
            "spark.sql.catalog.data_pipeline", "io.unitycatalog.spark.UCSingleCatalog"
        )
        .config("spark.sql.catalog.data_pipeline.uri", "http://localhost:8080")
        .config("spark.sql.catalog.data_pipeline.token", "")
        .config(
            "spark.sql.catalog.data_pipeline_error",
            "io.unitycatalog.spark.UCSingleCatalog",
        )
        .config("spark.sql.catalog.data_pipeline_error.uri", "http://localhost:8080")
        .config("spark.sql.catalog.data_pipeline_error.token", "")
    )
    spark = configure_spark_with_delta_pip(
        builder, extra_packages=["io.unitycatalog:unitycatalog-spark_2.13:0.4.0"]
    ).getOrCreate()

    return spark


spark = local_spark_resource()


print()
print()
print()

df = spark.read.table("data_pipeline_error.error.incident_logs")

df = df.toPandas()


df.to_csv("./test.csv", index=False)
