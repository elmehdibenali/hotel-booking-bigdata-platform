"""Table de features pour le modele de prediction d'annulation.

Ne contient QUE des variables connues au moment de la reservation :
lead_time_days, nights, price_per_night, price_total, channel, room_type,
nb_guests, booking_month, booking_dow, checkin_month. "status" et
"updated_at" ne sont jamais utilises comme feature (fuite de donnees) : ils
servent uniquement a calculer le label "is_cancelled" et le flag
"is_resolved", qui sont retires avant tout entrainement/scoring.

is_resolved = False <=> status == 'confirmed' <=> sejour futur, issue pas
encore connue : c'est exactement la population a scorer (voir score.py).
is_resolved = True <=> status in (cancelled, checked_in, no_show) :
reservation "terminee", label fiable pour l'entrainement (voir train_model.py).

Usage (dans le conteneur spark) :
    spark-submit --packages io.delta:delta-spark_2.12:3.2.0 features.py
"""

from pyspark.sql.functions import col, datediff, dayofweek, month, when

from spark_session import LAKEHOUSE_ROOT, build_spark_session

# Table lue (reservations nettoyees) et table ecrite (variables du modele).
SILVER_PATH = f"{LAKEHOUSE_ROOT}/silver/bookings"
FEATURES_PATH = f"{LAKEHOUSE_ROOT}/gold/features_ml"


def main() -> None:
    spark = build_spark_session("features-ml")

    # --- 1. Lecture des reservations nettoyees (couche Silver) ---
    silver_df = spark.read.format("delta").load(SILVER_PATH)

    # --- 2. Calcul des variables ---
    # lead_time_days  : delai entre la reservation et l'arrivee (en jours)
    # nights          : duree du sejour
    # price_per_night : prix moyen par nuit (protege contre la division par zero)
    # booking_month / booking_dow / checkin_month : saisonnalite
    #   (dayofweek : 1 = dimanche, ..., 7 = samedi)
    # is_cancelled    : la cible a predire (1 = annulee, 0 = non annulee)
    # is_resolved     : True si l'issue est connue ; sert a separer les lignes
    #                   d'entrainement (True) des lignes a predire (False)
    features_df = (
        silver_df.withColumn("lead_time_days", datediff(col("check_in"), col("booking_date")))
        .withColumn("nights", datediff(col("check_out"), col("check_in")))
        .withColumn(
            "price_per_night",
            when(col("nights") > 0, col("price_total") / col("nights")).otherwise(col("price_total")),
        )
        .withColumn("booking_month", month(col("booking_date")))
        .withColumn("booking_dow", dayofweek(col("booking_date")))
        .withColumn("checkin_month", month(col("check_in")))
        .withColumn("is_cancelled", (col("status") == "cancelled").cast("int"))
        .withColumn("is_resolved", col("status") != "confirmed")
        # "status" n'est pas selectionne : il donnerait la reponse au modele.
        # booking_id et booking_date sont gardes pour identifier la ligne et pour
        # le decoupage train/test, mais ne sont pas des variables du modele.
        .select(
            "booking_id",
            "booking_date",
            "lead_time_days",
            "nights",
            "price_per_night",
            "price_total",
            "channel",
            "room_type",
            "nb_guests",
            "booking_month",
            "booking_dow",
            "checkin_month",
            "is_cancelled",
            "is_resolved",
        )
    )

    # --- 3. Ecriture de la table Delta (remplacee a chaque execution) ---
    features_df.write.format("delta").mode("overwrite").save(FEATURES_PATH)

    # --- 4. Controle : nombre de lignes pour l'entrainement et a predire ---
    total = features_df.count()
    resolved = features_df.filter(col("is_resolved")).count()
    print(f"features_ml ecrit dans {FEATURES_PATH} : {total} lignes")
    print(f"  dont {resolved} resolues (entrainement) et {total - resolved} a scorer")

    features_df.show(5, truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()
