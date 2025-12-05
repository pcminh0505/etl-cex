"""
Schedules for CEX ETL Pipeline.

Daily schedule at 2:00 AM to run the dbt transformation pipeline.
Follows T-1 pattern: processes data for the previous day.
"""

from datetime import timedelta

import dagster as dg


@dg.schedule(
    cron_schedule="0 2 * * *",  # Daily at 2:00 AM
    target=dg.AssetSelection.groups("dbt_models"),
    default_status=dg.DefaultScheduleStatus.STOPPED,
    execution_timezone="UTC",
)
def daily_dbt_schedule(context: dg.ScheduleEvaluationContext) -> dg.RunRequest:
    """
    Daily schedule for dbt transformation pipeline.

    Runs at 2:00 AM UTC to process the previous day's data (T-1 pattern).

    Example:
    - Schedule fires at 2025-05-11 02:00 UTC
    - Processes partition for 2025-05-10 (previous day)
    """
    # T-1: Process yesterday's data
    partition_date = (context.scheduled_execution_time - timedelta(days=1)).strftime(
        "%Y-%m-%d"
    )

    return dg.RunRequest(
        run_key=f"dbt_daily_{partition_date}",
        partition_key=partition_date,
        tags={
            "scheduled": "true",
            "schedule_name": "daily_dbt_schedule",
            "partition_date": partition_date,
        },
    )
