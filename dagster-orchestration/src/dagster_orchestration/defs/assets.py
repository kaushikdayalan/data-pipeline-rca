# import dagster as dg
# from src.dagster_orchestration.pipelines.ingestion import ingestion_into_bronze


# @dg.asset
# def ingest_users_into_bronze(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
#     table_name = "users"
#     source_file = "/Users/kaushik/projects/ai-data-pipeline-monitor/datasets/users.csv"
#     table_save_path = f"/Users/kaushik/projects/ai-data-pipeline-monitor/datasets/delta_lake/bronze/{table_name}"
#     df = ingestion_into_bronze(path=source_file, table_save_path=table_save_path)
#     row_count = df.count()
#     return dg.MaterializeResult(
#         metadata={
#             "table_name": table_name,
#             "source_path": source_file,
#             "row_count": row_count,
#         }
#     )


### Example code

# import dagster as dg
# from dagster_duckdb import DuckDBResource

# @dg.asset
# def users(duckdb_res: DuckDBResource) -> str:
#     csv_file = "/Users/kaushik/projects/ai-data-pipeline-monitor/datasets/users.csv"
#     table_name = "users"

#     with duckdb_res.get_connection() as conn:
#         conn.execute(
#             f"""
#             CREATE OR REPLACE TABLE {table_name} AS
#             SELECT * FROM read_csv_auto('{csv_file}')
#             """
#         )

#     return table_name
