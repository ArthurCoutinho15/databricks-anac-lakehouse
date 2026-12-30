from databricks.feature_engineering import FeatureEngineeringClient
from pyspark.sql import DataFrame, SparkSession


def create_or_replace_feature_table(
    spark: SparkSession,
    table_name: str,
    df: DataFrame,
    primary_keys: list[str],
    description: str,
    timestamp_keys: list[str] | None = None,
) -> None:
    """Recompute a feature table from scratch.

    FeatureEngineeringClient.write_table only supports mode="merge" -- there is no
    overwrite mode, so a full batch recompute (every feature table here is a full
    recompute, not incremental) has to drop and recreate instead.
    """
    spark.sql(f"DROP TABLE IF EXISTS {table_name}")

    FeatureEngineeringClient().create_table(
        name=table_name,
        primary_keys=primary_keys,
        timestamp_keys=timestamp_keys,
        df=df,
        description=description,
    )
