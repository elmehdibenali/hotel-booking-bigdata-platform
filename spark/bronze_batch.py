"""Bronze batch : ingestion brute, sans transformation, de l'historique CSV.

Lit data/bookings_history.csv et écrit la table Delta
lakehouse/bronze/bookings_batch, en ajoutant uniquement les métadonnées
techniques ingestion_ts et source.

Usage (dans le conteneur spark) :
    spark-submit --packages io.delta:delta-spark_2.12:3.2.0,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
        apps/bronze_batch.py
"""

from pyspark.sql.functions import current_timestamp, lit
from pyspark.sql.types import (
    DateType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

from spark_session import DATA_ROOT, LAKEHOUSE_ROOT, build_spark_session

CSV_PATH = f"{DATA_ROOT}/bookings_history.csv"
TABLE_PATH = f"{LAKEHOUSE_ROOT}/bronze/bookings_batch"

# Schéma identique aux colonnes générées par simulator/generate_history.py
# (sous-ensemble de public.bookings : pas de booking_id ni updated_at, qui
# sont générés par Postgres).
SCHEMA = StructType(
    [
        StructField("hotel_id", IntegerType(), True),
        StructField("guest_name", StringType(), True),
        StructField("guest_email", StringType(), True),
        StructField("guest_phone", StringType(), True),
        StructField("room_type", StringType(), True),
        StructField("channel", StringType(), True),
        StructField("booking_date", DateType(), True),
        StructField("check_in", DateType(), True),
        StructField("check_out", DateType(), True),
        StructField("nb_guests", IntegerType(), True),
        StructField("price_total", DoubleType(), True),
        StructField("status", StringType(), True),
    ]
)


def main() -> None:
    spark = build_spark_session("bronze-batch")

    df = spark.read.csv(CSV_PATH, header=True, schema=SCHEMA)

    bronze_df = df.withColumn("ingestion_ts", current_timestamp()).withColumn(
        "source", lit("csv_history")
    )

    bronze_df.write.format("delta").mode("overwrite").save(TABLE_PATH)

    print(f"Lignes écrites dans {TABLE_PATH} : {bronze_df.count()}")
    bronze_df.printSchema()

    spark.stop()


if __name__ == "__main__":
    main()
