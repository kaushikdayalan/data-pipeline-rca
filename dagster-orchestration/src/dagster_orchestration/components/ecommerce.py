import logging
import traceback
import dagster as dg
from datetime import date
from dagster_orchestration.pipelines.ingestion import (
    read_csv,
    add_ingestion_metadata,
    write_to_bronze,
)
from dagster_orchestration.incedent_report import IncidentReport

incident_reporter = IncidentReport()


class Sources(dg.Model):
    source_path: str
    table_name: str


class Ecommerce(dg.Component, dg.Model, dg.Resolvable):
    sources: list[Sources]
    catalog: str
    schema_name: str
    save_path: str

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        bronze_sources = []

        for source in self.sources:
            bronze_sources.append(self._build_bronze_asset(source))

        return dg.Definitions(assets=bronze_sources)

    def _build_bronze_asset(self, source: Sources):

        @dg.asset(name=source.table_name, group_name="bronze")
        def ingest(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
            try:
                table_save_path = f"{self.save_path}/{source.table_name}"
                table_name = f"{self.catalog}.{self.schema_name}.{source.table_name}"
                batch_id = f"{date.today()}_{table_name}"
                run_id = context.run_id

                df = read_csv(
                    path=source.source_path,
                )

                df = add_ingestion_metadata(
                    df=df,
                    source_file_path=source.source_path,
                    run_id=run_id,
                    table_name=table_name,
                    batch_id=batch_id,
                )
                row_count = df.count()

                write_to_bronze(
                    df=df, table_name=table_name, table_save_path=table_save_path
                )

                logging.info("Hello from logging")

                return dg.MaterializeResult(
                    metadata={
                        "table_name": table_name,
                        "source_path": source.source_path,
                        "taza1ble_save_path": table_save_path,
                        "row_count": row_count,
                    }
                )
            except Exception as e:
                incident_reporter.add_incident(
                    batch_id=batch_id,
                    job_id=run_id,
                    error_type=f"{table_name}_ingestion_failure",
                    error=str(e),
                    stack_trace=traceback.format_exc(),
                    table_name=table_name,
                    column_name=None,
                    upstream_tables=None,
                    downstream_tables=f"cleaned_{source.table_name}",
                    lineage=None,
                )
                raise

        return ingest
