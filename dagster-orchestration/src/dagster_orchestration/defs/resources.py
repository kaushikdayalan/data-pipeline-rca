import dagster as dg
from dagster_duckdb import DuckDBResource

# global variabes
duckdb_resources = DuckDBResource(
    database="/Users/kaushik/projects/ai-data-pipeline-monitor/datasets/duckdb/ecommerce_db.duckdb"
)


@dg.definitions
def resources() -> dg.Definitions:
    return dg.Definitions(resources={"duckdb_res": duckdb_resources})
