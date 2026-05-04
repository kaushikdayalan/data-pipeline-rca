import dagster as dg
from dagster_orchestration.pipelines.silver.base_pipeline import (
    PipelineConfig,
    TransformPipeline,
)
from dagster_orchestration.pipelines.silver.users import UserTransform
from dagster_orchestration.pipelines.silver.product import ProductTransform
from dagster_orchestration.pipelines.silver.orders import OrdersTransform

external_save_path = (
    "/Users/kaushik/projects/ai-data-pipeline-monitor/datasets/data_lake/silver/tables"
)


@dg.asset(deps=[dg.AssetKey("users")], group_name="silver", name="cleaned_users")
def cleaned_users(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    pipeline_config = PipelineConfig(
        catalog="data_pipeline",
        bronze_table="users",
        silver_table="cleaned_users",
        silver_table_storage_path="/Users/kaushik/projects/ai-data-pipeline-monitor/datasets/data_lake/silver/tables/cleaned_users",
    )
    pipeline = TransformPipeline(
        pipeline_config=pipeline_config,
        transform_fn=UserTransform.transform,
        validate_fn=UserTransform.validate,
    )

    df = pipeline.read_bronze_batch()
    df, invalid = pipeline.process(df=df, job_run_id=context.run_id)
    pipeline.append_batch(df=df)

    return dg.MaterializeResult(
        metadata={
            "bronze_table": pipeline.bronze_table,
            "silver_table": pipeline.silver_table,
            "silver_table_storage": pipeline_config.silver_table_storage_path,
        }
    )


@dg.asset(deps=[dg.AssetKey("products")], group_name="silver", name="cleaned_products")
def cleaned_products(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    pipeline_config = PipelineConfig(
        catalog="data_pipeline",
        bronze_table="products",
        silver_table="cleaned_products",
        silver_table_storage_path="/Users/kaushik/projects/ai-data-pipeline-monitor/datasets/data_lake/silver/tables/cleaned_products",
    )

    pipeline = TransformPipeline(
        pipeline_config=pipeline_config,
        transform_fn=ProductTransform.transform,
        validate_fn=ProductTransform.validate,
    )

    df = pipeline.read_bronze_batch()
    df, invalid = pipeline.process(df=df, job_run_id=context.run_id)
    pipeline.append_batch(df=df)

    return dg.MaterializeResult(
        metadata={
            "bronze_table": pipeline.bronze_table,
            "silver_table": pipeline.silver_table,
            "silver_table_storage": pipeline_config.silver_table_storage_path,
        }
    )


@dg.asset(deps=[dg.AssetKey("orders")], group_name="silver", name="cleaned_orders")
def cleaned_orders(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    pipeline_config = PipelineConfig(
        catalog="data_pipeline",
        bronze_table="orders",
        silver_table="cleaned_orders",
        silver_table_storage_path="/Users/kaushik/projects/ai-data-pipeline-monitor/datasets/data_lake/silver/tables/cleaned_orders",
    )

    pipeline = TransformPipeline(
        pipeline_config=pipeline_config,
        transform_fn=OrdersTransform.transform,
        validate_fn=OrdersTransform.validate,
    )

    df = pipeline.read_bronze_batch()
    df, invalid = pipeline.process(df=df, job_run_id=context.run_id)
    pipeline.append_batch(df=df)

    return dg.MaterializeResult(
        metadata={
            "bronze_table": pipeline.bronze_table,
            "silver_table": pipeline.silver_table,
            "silver_table_storage": pipeline_config.silver_table_storage_path,
        }
    )


# @dg.asset(deps=[dg.AssetKey("orders")], group_name="silver", name="cleaned_orders")
# def cleaned_orders(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
#     pipeline_config = PipelineConfig(
#         catalog="data_pipeline",
#         bronze_table="orders",
#         silver_table="cleaned_orders",
#         silver_table_storage_path="/Users/kaushik/projects/ai-data-pipeline-monitor/datasets/data_lake/silver/tables/cleaned_orders",
#     )
#     pipeline = UsersBronzeToSilver(pipeline_config=pipeline_config)

#     df = pipeline.read_bronze_table()
#     df = pipeline.type_cast_table(df=df)
#     valid_df, invalid_df = pipeline.validate_table(df=df)
#     valid_df = pipeline.add_metadata(df=valid_df, job_run_id=context.run_id)
#     pipeline.write_to_silver(df=valid_df)

#     return dg.MaterializeResult(
#         metadata={
#             "bronze_table": pipeline.bronze_table,
#             "silver_table": pipeline.silver_table,
#             "silver_table_storage": pipeline_config.silver_table_storage_path,
#         }
#     )


# @dg.asset(deps=[dg.AssetKey("events")], group_name="silver", name="cleaned_events")
# def cleaned_events(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
#     pipeline_config = PipelineConfig(
#         catalog="data_pipeline",
#         bronze_table="events",
#         silver_table="cleaned_events",
#         silver_table_storage_path="/Users/kaushik/projects/ai-data-pipeline-monitor/datasets/data_lake/silver/tables/cleaned_events",
#     )
#     pipeline = TransformPipeline(pipeline_config=pipeline_config)

#     df = pipeline.read_bronze_table()
#     df = pipeline.type_cast_table(df=df)
#     valid_df, invalid_df = pipeline.validate_table(df=df)
#     valid_df = pipeline.add_metadata(df=valid_df, job_run_id=context.run_id)
#     pipeline.write_to_silver(df=valid_df)

#     return dg.MaterializeResult(
#         metadata={
#             "bronze_table": pipeline.bronze_table,
#             "silver_table": pipeline.silver_table,
#             "silver_table_storage": pipeline_config.silver_table_storage_path,
#         }
#     )
