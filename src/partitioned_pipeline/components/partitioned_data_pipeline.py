"""Partitioned Data Pipeline Component.

This component demonstrates runtime-configurable parameters with run_id partitioning:
- Date ranges for processing windows
- Environment settings for connections
- Processing options like batch sizes, filters, and output formats
- Run ID partitioning for parallel, independent processing of each run

Each run_id becomes a partition key, allowing you to:
- Materialize specific run_ids independently
- Track materialization status per run_id
- Backfill specific partitions without affecting others
"""

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

from dagster import (
    AssetExecutionContext,
    AssetKey,
    Config,
    Definitions,
    StaticPartitionsDefinition,
    asset,
)
from dagster.components import (
    Component,
    ComponentLoadContext,
    Resolvable,
)
from pydantic import Field


# =============================================================================
# COMPONENT DEFINITION-TIME CONFIG (set in YAML, supports env vars)
# =============================================================================

@dataclass
class DateRangeConfig(Resolvable):
    """Date range configuration (YAML defaults, supports env vars)."""
    start_date: str = "2024-01-01"
    end_date: str = "2024-12-31"
    include_today: bool = False


@dataclass
class EnvironmentConfig(Resolvable):
    """Environment configuration (YAML defaults, supports env vars).

    Example YAML with env vars:
        environment:
          environment: ${PIPELINE_ENV:dev}
          api_endpoint: ${API_ENDPOINT:https://api.example.com/v1}
          database_connection: ${DATABASE_URL:postgresql://localhost:5432/demo}
    """
    environment: str = "dev"
    api_endpoint: str = "https://api.example.com/v1"
    database_connection: str = "postgresql://localhost:5432/demo"
    enable_ssl: bool = True


@dataclass
class ProcessingConfig(Resolvable):
    """Processing options (YAML defaults, supports env vars)."""
    batch_size: int = 1000
    max_retries: int = 3
    filter_expression: str = ""
    output_format: str = "parquet"
    enable_deduplication: bool = True
    compression: str = "snappy"


def create_runtime_config_class(
    default_demo_mode: bool,
    default_date_range: DateRangeConfig,
    default_environment: EnvironmentConfig,
    default_processing: ProcessingConfig,
):
    """Factory function to create a Config class with YAML defaults.

    This allows the Launchpad to show the actual default values from
    the YAML configuration, including resolved environment variables.
    """

    class DateRangeRuntimeConfig(Config):
        """Runtime-configurable date range (defaults from YAML)."""
        start_date: str = Field(default=default_date_range.start_date, description="Start date (YYYY-MM-DD)")
        end_date: str = Field(default=default_date_range.end_date, description="End date (YYYY-MM-DD)")
        include_today: bool = Field(default=default_date_range.include_today, description="Include today's data")

    class EnvironmentRuntimeConfig(Config):
        """Runtime-configurable environment (defaults from YAML/env vars)."""
        environment: str = Field(default=default_environment.environment, description="Environment: dev, staging, prod")
        api_endpoint: str = Field(default=default_environment.api_endpoint, description="API endpoint URL")
        database_connection: str = Field(default=default_environment.database_connection, description="Database connection string")
        enable_ssl: bool = Field(default=default_environment.enable_ssl, description="Enable SSL for connections")

    class ProcessingRuntimeConfig(Config):
        """Runtime-configurable processing options (defaults from YAML)."""
        batch_size: int = Field(default=default_processing.batch_size, description="Records per batch")
        max_retries: int = Field(default=default_processing.max_retries, description="Max retry attempts")
        filter_expression: str = Field(default=default_processing.filter_expression, description="SQL-like filter expression")
        output_format: str = Field(default=default_processing.output_format, description="Output format: json, parquet, csv")
        enable_deduplication: bool = Field(default=default_processing.enable_deduplication, description="Remove duplicate records")
        compression: str = Field(default=default_processing.compression, description="Compression: snappy, gzip, none")

    class PipelineRuntimeConfig(Config):
        """Combined runtime config - all values editable in Launchpad.

        Default values come from the component's YAML configuration,
        including any environment variables that were resolved.

        Note: The run_id is handled via partitioning, not config.
        """
        demo_mode: bool = Field(default=default_demo_mode, description="Use synthetic demo data (true) or real connections (false)")
        date_range: DateRangeRuntimeConfig = Field(default_factory=DateRangeRuntimeConfig)
        environment: EnvironmentRuntimeConfig = Field(default_factory=EnvironmentRuntimeConfig)
        processing: ProcessingRuntimeConfig = Field(default_factory=ProcessingRuntimeConfig)

    return PipelineRuntimeConfig


@dataclass
class PartitionedDataPipelineComponent(Component, Resolvable):
    """A configurable data pipeline component with run_id PARTITIONING.

    Unlike the non-partitioned version where run_ids are a config list,
    this component creates a partition for EACH run_id. This enables:
    - Independent materialization per run_id
    - Backfill specific run_ids without affecting others
    - Clear visibility into which run_ids have been processed
    - Parallel execution across run_ids

    Configuration flows:
    1. YAML sets DEFAULT values (can include env vars like ${API_ENDPOINT})
    2. Dagster resolves env vars at load time
    3. User can OVERRIDE any value in the Launchpad before running
    4. run_id is selected via partition selection (not config)

    Example YAML:
    ```yaml
    type: partitioned_pipeline.components.PartitionedDataPipelineComponent
    attributes:
      pipeline_name: sales
      demo_mode: true
      run_ids: ["run_001", "run_002", "run_003"]  # Creates 3 partitions

      date_range:
        start_date: "2024-01-01"
        end_date: "2024-06-30"

      environment:
        environment: dev
        api_endpoint: "https://api.sales.example.com/v2"

      processing:
        batch_size: 5000
        output_format: parquet
    ```
    """

    pipeline_name: str
    demo_mode: bool = True
    run_ids: list[str] = None  # List of run_id partition keys
    date_range: DateRangeConfig = None
    environment: EnvironmentConfig = None
    processing: ProcessingConfig = None

    def __post_init__(self):
        if self.date_range is None:
            object.__setattr__(self, 'date_range', DateRangeConfig())
        if self.environment is None:
            object.__setattr__(self, 'environment', EnvironmentConfig())
        if self.processing is None:
            object.__setattr__(self, 'processing', ProcessingConfig())
        if self.run_ids is None:
            object.__setattr__(self, 'run_ids', ["run_001"])

    def _generate_demo_data(self, asset_name: str, run_id: str, config) -> dict[str, Any]:
        """Generate synthetic demo data based on asset type and run_id."""
        import random

        # Seed based on run_id for reproducible demo data
        seed = hash(run_id) % (2**32)
        random.seed(seed)

        if "raw" in asset_name:
            return {
                "run_id": run_id,
                "records": [
                    {
                        "id": i,
                        "run_id": run_id,
                        "timestamp": f"{config.date_range.start_date}T{random.randint(0,23):02d}:00:00Z",
                        "value": round(random.uniform(100, 10000), 2),
                        "category": random.choice(["A", "B", "C"]),
                    }
                    for i in range(100)
                ],
                "metadata": {
                    "source": "demo_generator",
                    "pipeline": self.pipeline_name,
                    "partition_key": run_id,
                    "batch_size": config.processing.batch_size,
                },
            }
        elif "cleaned" in asset_name:
            return {
                "run_id": run_id,
                "records": [
                    {"id": i, "run_id": run_id, "value": round(random.uniform(100, 10000), 2), "is_valid": True}
                    for i in range(95)
                ],
                "stats": {"total": 100, "valid": 95, "invalid": 5, "partition": run_id},
            }
        elif "aggregated" in asset_name:
            return {
                "run_id": run_id,
                "daily_totals": [
                    {"date": f"2024-01-{i:02d}", "total": round(random.uniform(5000, 50000), 2)}
                    for i in range(1, 31)
                ],
                "summary": {"avg_daily": 25000.0, "trend": "increasing", "partition": run_id},
            }
        elif "enriched" in asset_name:
            return {
                "run_id": run_id,
                "records": [
                    {
                        "id": i,
                        "run_id": run_id,
                        "value": round(random.uniform(100, 10000), 2),
                        "category": random.choice(["A", "B", "C"]),
                        "risk_score": round(random.uniform(0, 1), 3),
                        "segment": random.choice(["high_value", "medium_value", "low_value"]),
                    }
                    for i in range(95)
                ]
            }
        else:  # export
            return {
                "run_id": run_id,
                "exported_records": 95,
                "format": config.processing.output_format,
                "compression": config.processing.compression,
                "destination": f"s3://bucket/{self.pipeline_name}/{run_id}/output.{config.processing.output_format}",
            }

    def _fetch_real_data(self, asset_name: str, run_id: str, config, context: AssetExecutionContext) -> dict[str, Any]:
        """Fetch real data from configured sources (production mode)."""
        context.log.info(
            f"Fetching real data from {config.environment.api_endpoint} "
            f"for run_id={run_id}, date range {config.date_range.start_date} to {config.date_range.end_date}"
        )
        context.log.info(f"Environment: {config.environment.environment}")
        context.log.info(f"SSL enabled: {config.environment.enable_ssl}")

        return {
            "run_id": run_id,
            "status": "production_mode",
            "api_endpoint": config.environment.api_endpoint,
            "date_range": {
                "start": config.date_range.start_date,
                "end": config.date_range.end_date,
            },
            "config": {
                "batch_size": config.processing.batch_size,
                "retries": config.processing.max_retries,
                "filter": config.processing.filter_expression,
            },
        }

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        """Build Dagster definitions with run_id partitioning."""
        component = self

        # Create partitions from run_ids
        run_id_partitions = StaticPartitionsDefinition(component.run_ids)

        # Create Config class with defaults from YAML (including resolved env vars)
        PipelineRuntimeConfig = create_runtime_config_class(
            default_demo_mode=component.demo_mode,
            default_date_range=component.date_range,
            default_environment=component.environment,
            default_processing=component.processing,
        )

        @asset(
            key=AssetKey(["raw", f"{component.pipeline_name}_ingested"]),
            partitions_def=run_id_partitions,
            metadata={
                "pipeline": component.pipeline_name,
                "stage": "ingestion",
                "default_demo_mode": str(component.demo_mode),
                "default_api_endpoint": component.environment.api_endpoint,
                "partition_type": "run_id",
            },
        )
        def raw_data_ingestion(context: AssetExecutionContext, config: PipelineRuntimeConfig) -> dict[str, Any]:
            """Ingest raw data from configured source for a specific run_id partition.

            The run_id is determined by the partition key, not configuration.
            This enables independent materialization of each run_id.

            Runtime config (editable in Launchpad):
            - demo_mode: Use synthetic data or real connections
            - date_range.start_date / end_date: Processing window
            - processing.batch_size: Records per batch
            """
            run_id = context.partition_key
            context.log.info(f"=== Pipeline: {component.pipeline_name} | Run ID: {run_id} ===")
            context.log.info(f"Demo mode: {config.demo_mode}")
            context.log.info(f"Date range: {config.date_range.start_date} to {config.date_range.end_date}")
            context.log.info(f"Batch size: {config.processing.batch_size}")
            context.log.info(f"API endpoint: {config.environment.api_endpoint}")

            if config.demo_mode:
                context.log.info("Running in DEMO MODE - generating synthetic data")
                return component._generate_demo_data("raw", run_id, config)
            else:
                return component._fetch_real_data("raw", run_id, config, context)

        @asset(
            key=AssetKey(["processed", f"{component.pipeline_name}_cleaned"]),
            deps=[AssetKey(["raw", f"{component.pipeline_name}_ingested"])],
            partitions_def=run_id_partitions,
            metadata={"pipeline": component.pipeline_name, "stage": "cleaning", "partition_type": "run_id"},
        )
        def cleaned_data(context: AssetExecutionContext, config: PipelineRuntimeConfig) -> dict[str, Any]:
            """Clean and validate the ingested data for a specific run_id."""
            run_id = context.partition_key
            context.log.info(f"Cleaning data for pipeline: {component.pipeline_name} | Run ID: {run_id}")
            context.log.info(f"Deduplication: {config.processing.enable_deduplication}")
            if config.processing.filter_expression:
                context.log.info(f"Applying filter: {config.processing.filter_expression}")

            if config.demo_mode:
                return component._generate_demo_data("cleaned", run_id, config)
            else:
                return component._fetch_real_data("cleaned", run_id, config, context)

        @asset(
            key=AssetKey(["processed", f"{component.pipeline_name}_aggregated"]),
            deps=[AssetKey(["processed", f"{component.pipeline_name}_cleaned"])],
            partitions_def=run_id_partitions,
            metadata={"pipeline": component.pipeline_name, "stage": "aggregation", "partition_type": "run_id"},
        )
        def aggregated_data(context: AssetExecutionContext, config: PipelineRuntimeConfig) -> dict[str, Any]:
            """Aggregate cleaned data by time periods for a specific run_id."""
            run_id = context.partition_key
            context.log.info(f"Aggregating data for pipeline: {component.pipeline_name} | Run ID: {run_id}")
            context.log.info(f"Window: {config.date_range.start_date} to {config.date_range.end_date}")

            if config.demo_mode:
                return component._generate_demo_data("aggregated", run_id, config)
            else:
                return component._fetch_real_data("aggregated", run_id, config, context)

        @asset(
            key=AssetKey(["enriched", f"{component.pipeline_name}_enriched"]),
            deps=[AssetKey(["processed", f"{component.pipeline_name}_aggregated"])],
            partitions_def=run_id_partitions,
            metadata={"pipeline": component.pipeline_name, "stage": "enrichment", "partition_type": "run_id"},
        )
        def enriched_data(context: AssetExecutionContext, config: PipelineRuntimeConfig) -> dict[str, Any]:
            """Enrich aggregated data with external information for a specific run_id."""
            run_id = context.partition_key
            context.log.info(f"Enriching data for pipeline: {component.pipeline_name} | Run ID: {run_id}")
            context.log.info(f"Environment: {config.environment.environment}")
            context.log.info(f"API endpoint: {config.environment.api_endpoint}")

            if config.demo_mode:
                return component._generate_demo_data("enriched", run_id, config)
            else:
                return component._fetch_real_data("enriched", run_id, config, context)

        @asset(
            key=AssetKey(["export", f"{component.pipeline_name}_output"]),
            deps=[AssetKey(["enriched", f"{component.pipeline_name}_enriched"])],
            partitions_def=run_id_partitions,
            metadata={"pipeline": component.pipeline_name, "stage": "export", "partition_type": "run_id"},
        )
        def exported_data(context: AssetExecutionContext, config: PipelineRuntimeConfig) -> dict[str, Any]:
            """Export enriched data in the configured format for a specific run_id."""
            run_id = context.partition_key
            context.log.info(f"Exporting data for pipeline: {component.pipeline_name} | Run ID: {run_id}")
            context.log.info(f"Output format: {config.processing.output_format}")
            context.log.info(f"Compression: {config.processing.compression}")

            if config.demo_mode:
                return component._generate_demo_data("export", run_id, config)
            else:
                return component._fetch_real_data("export", run_id, config, context)

        return Definitions(assets=[
            raw_data_ingestion,
            cleaned_data,
            aggregated_data,
            enriched_data,
            exported_data,
        ])
