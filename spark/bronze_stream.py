"""Couche Bronze : enregistre en continu les événements CDC de Kafka dans Delta."""

import argparse

from pyspark.sql.functions import col, current_timestamp, lit

from spark_session import LAKEHOUSE_ROOT, build_spark_session

# Adresse de Kafka dans le réseau Docker, topic alimenté par Debezium, table
# écrite, et checkpoint (mémorise les offsets déjà lus).
KAFKA_BOOTSTRAP = "kafka:29092"
TOPIC = "hotel.public.bookings"
TABLE_PATH = f"{LAKEHOUSE_ROOT}/bronze/bookings_cdc"
CHECKPOINT_PATH = f"{LAKEHOUSE_ROOT}/checkpoints/bookings_cdc"


def main() -> None:
    # --- 1. Option --duration : durée du stream en secondes ---
    parser = argparse.ArgumentParser(description="Bronze streaming depuis Kafka.")
    parser.add_argument(
        "--duration",
        type=int,
        default=None,
        help="arrête le stream après N secondes (sinon tourne indéfiniment)",
    )
    args = parser.parse_args()

    spark = build_spark_session("bronze-stream")

    # --- 2. Lecture du topic Kafka en continu ---
    # "earliest" ne sert qu'au premier lancement ; ensuite, la lecture reprend
    # là où le checkpoint s'est arrêté.
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .load()
    )

    # --- 3. Mise en forme : message brut + métadonnées Kafka ---
    # Le message n'est pas décodé ici, c'est le rôle de silver.py.
    bronze_stream_df = (
        raw.select(
            col("value").cast("string").alias("value"),
            col("topic"),
            col("partition"),
            col("offset"),
            col("timestamp").alias("kafka_timestamp"),
        )
        .withColumn("ingestion_ts", current_timestamp())
        .withColumn("source", lit("cdc_kafka"))
    )

    # --- 4. Écriture continue : "append" ajoute les nouveaux messages à la table ---
    query = (
        bronze_stream_df.writeStream.format("delta")
        .option("checkpointLocation", CHECKPOINT_PATH)
        .outputMode("append")
        .start(TABLE_PATH)
    )

    print(f"Streaming CDC démarré : {TOPIC} -> {TABLE_PATH}")

    # --- 5. Arrêt après N secondes, ou exécution sans fin (Ctrl+C) ---
    if args.duration:
        query.awaitTermination(args.duration)
        query.stop()
        print(f"Stream arrêté après {args.duration}s.")
    else:
        query.awaitTermination()


if __name__ == "__main__":
    main()
