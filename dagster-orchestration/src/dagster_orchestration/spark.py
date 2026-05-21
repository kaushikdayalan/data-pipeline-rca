from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip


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
