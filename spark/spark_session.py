"""Construction partagée de la SparkSession avec le support Delta Lake."""

from pyspark.sql import SparkSession

LAKEHOUSE_ROOT = "/opt/bitnami/spark/lakehouse"
DATA_ROOT = "/opt/bitnami/spark/data"


def build_spark_session(app_name: str) -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .getOrCreate()
    )
