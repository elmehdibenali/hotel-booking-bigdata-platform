"""Construction partagée de la SparkSession avec le support Delta Lake.

Module importé par tous les jobs Spark du projet : il évite de répéter la même
configuration dans chaque script et centralise les chemins des données.
"""

from pyspark.sql import SparkSession

# Dossiers du conteneur spark, montes depuis lakehouse/ et data/ du projet
# (voir docker-compose.yml).
LAKEHOUSE_ROOT = "/opt/bitnami/spark/lakehouse"
DATA_ROOT = "/opt/bitnami/spark/data"


# app_name : nom du job, visible dans les logs et l'interface Spark.
def build_spark_session(app_name: str) -> SparkSession:
    return (
        # Les deux options activent Delta Lake : la premiere ajoute ses commandes SQL,
        # la seconde permet au catalogue Spark de gerer les tables Delta.
        # getOrCreate() reutilise la session si elle existe deja.
        SparkSession.builder.appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .getOrCreate()
    )
