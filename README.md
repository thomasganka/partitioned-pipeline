# Partitioned Data Pipeline Demo

A Dagster demonstration project showcasing **run_id partitioning** for configurable data pipelines. This project extends the configurable-pipeline pattern by making each `run_id` a partition key, enabling independent materialization and backfill capabilities.

## Key Features

### Run ID Partitioning
Unlike the non-partitioned version where run_ids are a config list, this component creates a **partition for each run_id**. This enables:

- **Independent materialization** per run_id
- **Backfill specific run_ids** without affecting others
- **Clear visibility** into which run_ids have been processed
- **Parallel execution** across run_ids

### Runtime Configuration
All pipeline parameters remain configurable at runtime via the Dagster Launchpad:
- Date ranges for processing windows
- Environment settings (dev/staging/prod)
- Processing options (batch size, filters, output format)
- Demo mode toggle

### Demo Mode
Toggle between:
- **Demo mode (true)**: Generates synthetic data for demonstrations
- **Production mode (false)**: Connects to real APIs and databases

## Project Structure

```
src/partitioned_pipeline/
├── definitions.py                 # Main entry point
├── components/
│   ├── __init__.py
│   ├── partitioned_data_pipeline.py  # Main component with run_id partitioning
│   └── scheduled_job_component.py    # Scheduling component
└── defs/
    └── pipelines/
        └── defs.yaml              # Pipeline and schedule configurations
```

## Pipelines

### Sales Pipeline
5 run_id partitions for quarterly and annual processing:
- `run_2024_q1`, `run_2024_q2`, `run_2024_q3`, `run_2024_q4`, `run_2024_annual`

### Marketing Pipeline
4 run_id partitions for campaign-based processing:
- `campaign_spring_2024`, `campaign_summer_2024`, `campaign_fall_2024`, `campaign_holiday_2024`

## Asset Flow

Each pipeline creates 5 partitioned assets:

```
raw/{pipeline}_ingested
        |
processed/{pipeline}_cleaned
        |
processed/{pipeline}_aggregated
        |
enriched/{pipeline}_enriched
        |
export/{pipeline}_output
```

## Schedules

| Schedule | Cron | Description |
|----------|------|-------------|
| daily_sales_pipeline | 0 6 * * * | Daily at 6 AM UTC |
| weekly_marketing_pipeline | 0 8 * * 1 | Monday at 8 AM UTC |
| quarterly_sales_run | 0 1 1 1,4,7,10 * | First of quarter months |
| hourly_sales_exports | 0 * * * * | Hourly exports |
| hourly_marketing_exports | 0 * * * * | Hourly exports |

## Getting Started

### Install Dependencies

```bash
uv sync
```

### Activate Virtual Environment

```bash
source .venv/bin/activate  # macOS/Linux
.venv\Scripts\activate     # Windows
```

### Run Dagster

```bash
dg dev
```

Open http://localhost:3000 to view the Dagster UI.

## Working with Partitions

### Materialize a Single Partition
In the Dagster UI, select an asset and choose a specific partition (e.g., `run_2024_q1`) to materialize.

### Backfill Multiple Partitions
Use the backfill feature to materialize multiple partitions in parallel.

### View Partition Status
The partition status view shows which run_ids have been materialized for each asset.

## Configuration Example

```yaml
type: partitioned_pipeline.components.PartitionedDataPipelineComponent
attributes:
  pipeline_name: sales
  demo_mode: true

  run_ids:
    - "run_2024_q1"
    - "run_2024_q2"
    - "run_2024_q3"
    - "run_2024_q4"

  date_range:
    start_date: "2024-01-01"
    end_date: "2024-06-30"

  environment:
    environment: dev
    api_endpoint: "https://api.example.com/v2"

  processing:
    batch_size: 5000
    output_format: parquet
```

## Learn More

- [Dagster Documentation](https://docs.dagster.io/)
- [Partitions Guide](https://docs.dagster.io/concepts/partitions-schedules-sensors/partitions)
- [Components Guide](https://docs.dagster.io/guides/build/projects/moving-to-components)
