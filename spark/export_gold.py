"""Exporte Gold vers PostgreSQL (schema analytics) via JDBC.

Aucune table exportee ne contient de PII : kpi_daily est un agregat,
predictions ne contient que booking_id/probabilite/prediction/metadonnees
(voir spark/silver.py pour le hachage des colonnes PII en amont).

Usage (dans le conteneur spark) :
    spark-submit --packages io.delta:delta-spark_2.12:3.2.0,org.postgresql:postgresql:42.7.4 \
        export_gold.py
"""

import os

from spark_session import LAKEHOUSE_ROOT, build_spark_session

# Connexion a PostgreSQL (nom du service dans le reseau Docker). Identifiants
# lus dans l'environnement, avec les valeurs de la demo par defaut.
JDBC_URL = "jdbc:postgresql://postgres:5432/hotel_db"
JDBC_PROPS = {
    "user": os.environ.get("POSTGRES_EXPORT_USER", "hotel"),
    "password": os.environ.get("POSTGRES_EXPORT_PASSWORD", "hotel"),
    "driver": "org.postgresql.Driver",
}


def main() -> None:
    spark = build_spark_session("export-gold")

    # --- 1. Export des KPI (affiches dans Superset) ---
    # "overwrite" recree la table a chaque export.
    kpi = spark.read.format("delta").load(f"{LAKEHOUSE_ROOT}/gold/kpi_daily")
    kpi.write.jdbc(JDBC_URL, "analytics.kpi_daily", mode="overwrite", properties=JDBC_PROPS)
    print(f"analytics.kpi_daily exporte : {kpi.count()} lignes")

    # --- 2. Export des predictions d'annulation ---
    predictions = spark.read.format("delta").load(f"{LAKEHOUSE_ROOT}/gold/predictions")
    predictions.write.jdbc(
        JDBC_URL, "analytics.predictions", mode="overwrite", properties=JDBC_PROPS
    )
    print(f"analytics.predictions exporte : {predictions.count()} lignes")

    spark.stop()


if __name__ == "__main__":
    main()
