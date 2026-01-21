"""Scheduled job component for flexible asset scheduling.

This component allows you to create schedules using asset key patterns
or explicit lists, making schedules maintainable and scalable.
Supports partitioned assets with optional partition selection.
"""

from typing import Optional, Sequence
import dagster as dg


class ScheduledJobComponent(dg.Component, dg.Model, dg.Resolvable):
    """Component for scheduling assets.

    Adds a Dagster schedule for a set of assets based on their keys.
    Supports partitioned assets - you can specify which partitions to run.

    The asset_keys should be a list of asset key paths (e.g., ["raw/sales_ingested", "export/sales_output"]).
    For partitioned assets, you can specify partition_keys to run specific partitions,
    or leave it empty to run all partitions.
    """

    job_name: str
    cron_schedule: str
    asset_keys: Sequence[str]
    partition_keys: Optional[Sequence[str]] = None  # Optional: specific partitions to run

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        """Build a scheduled job for the specified asset keys."""

        # Convert string paths to AssetKey objects
        keys = [dg.AssetKey(key.split("/")) for key in self.asset_keys]

        # Create asset selection from keys
        selection = dg.AssetSelection.assets(*keys)

        job = dg.define_asset_job(
            name=self.job_name,
            selection=selection,
        )

        # If partition_keys specified, create a schedule that targets those partitions
        if self.partition_keys:
            # Create a schedule that runs specific partitions
            @dg.schedule(
                job=job,
                cron_schedule=self.cron_schedule,
            )
            def partition_schedule(context: dg.ScheduleEvaluationContext):
                """Schedule that triggers runs for specific partitions."""
                for partition_key in self.partition_keys:
                    yield dg.RunRequest(
                        run_key=f"{self.job_name}_{partition_key}_{context.scheduled_execution_time}",
                        partition_key=partition_key,
                    )

            return dg.Definitions(
                schedules=[partition_schedule],
                jobs=[job],
            )
        else:
            # Standard schedule without partition specification
            schedule = dg.ScheduleDefinition(
                job=job,
                cron_schedule=self.cron_schedule,
            )

            return dg.Definitions(
                schedules=[schedule],
                jobs=[job],
            )
