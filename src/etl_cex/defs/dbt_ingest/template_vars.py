"""
Template variables for dbt component.

These variables are used in defs.yaml to provide dynamic values.
"""

import dagster as dg


@dg.template_var
def daily_partitions_def() -> dg.DailyPartitionsDefinition:
    """
    Daily partitions for T-1 batch processing.

    Start date matches the earliest transaction in the dataset.
    """
    return dg.DailyPartitionsDefinition(
        start_date="2025-05-10"
    )  # Earliest transaction date in the dataset
