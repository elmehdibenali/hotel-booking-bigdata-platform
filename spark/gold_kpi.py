"""Couche Gold : KPI journaliers et cube de reservations.

Choix de grain documente : les KPI sont calcules par date de SEJOUR (check_in),
pas par date de reservation. Autrement dit, une reservation de 3 nuits qui
arrive le 2026-06-01 contribue entierement (nuitees, revenu) a la date
2026-06-01, et non repartie nuit par nuit sur tout le sejour. C'est une
simplification documentee : un vrai calcul d'occupation journaliere
necessiterait d'eclater chaque sejour nuit par nuit (une ligne par
(date, hotel) occupee), ce qui n'est pas fait ici pour rester simple.
Consequence : taux_occupation peut, ponctuellement, depasser 100% si une
date concentre beaucoup de longs sejours qui arrivent ce jour-la.

Usage (dans le conteneur spark) :
    spark-submit --packages io.delta:delta-spark_2.12:3.2.0 gold_kpi.py
"""

from pyspark.sql.functions import (
    col,
    count,
    date_format,
    datediff,
    month,
    sum as spark_sum,
    when,
    year,
)

from spark_session import LAKEHOUSE_ROOT, build_spark_session

# Table lue (Silver) et tables ecrites (Gold).
SILVER_PATH = f"{LAKEHOUSE_ROOT}/silver/bookings"
KPI_DAILY_PATH = f"{LAKEHOUSE_ROOT}/gold/kpi_daily"
CUBE_BOOKINGS_PATH = f"{LAKEHOUSE_ROOT}/gold/cube_bookings"

# Capacite (nombre de chambres) par hotel. Valeur par defaut 100 si un
# hotel_id n'est pas dans la table.
DEFAULT_CAPACITY = 100
CAPACITY_PER_HOTEL = {1: 100, 2: 100, 3: 100, 4: 100, 5: 100}


def build_cube_bookings(silver_df):
    """Table denormalisee prete pour des requetes CUBE/ROLLUP."""
    return (
        # Colonnes calculees : duree du sejour, annulation (0/1), dimensions de date.
        silver_df.withColumn("nights", datediff(col("check_out"), col("check_in")))
        .withColumn("is_cancelled", (col("status") == "cancelled").cast("int"))
        .withColumn("checkin_year", year(col("check_in")))
        .withColumn("checkin_month", month(col("check_in")))
        .withColumn("checkin_year_month", date_format(col("check_in"), "yyyy-MM"))
        .select(
            "booking_id",
            "hotel_id",
            "channel",
            "room_type",
            "booking_date",
            "check_in",
            "check_out",
            "checkin_year",
            "checkin_month",
            "checkin_year_month",
            "nb_guests",
            "price_total",
            "nights",
            "status",
            "is_cancelled",
        )
    )


# Indicateurs par date d'arrivee, hotel et canal de vente.
def build_kpi_daily(cube_df):
    # Agregation : volumes, puis revenu et nuitees SANS les reservations annulees.
    grouped = cube_df.groupBy(
        col("check_in").alias("date"), "hotel_id", "channel"
    ).agg(
        count("*").alias("nb_reservations"),
        spark_sum("is_cancelled").alias("nb_annulations"),
        spark_sum(when(col("is_cancelled") == 0, col("price_total")).otherwise(0.0)).alias(
            "revenu"
        ),
        spark_sum(when(col("is_cancelled") == 0, col("nights")).otherwise(0)).alias(
            "nuitees"
        ),
    )

    capacity_map = CAPACITY_PER_HOTEL

    # Construction d'une colonne "capacite_hotel" via une chaine de when().
    cap_expr = when(col("hotel_id") == list(capacity_map.keys())[0], list(capacity_map.values())[0])
    for hotel_id, capacity in list(capacity_map.items())[1:]:
        cap_expr = cap_expr.when(col("hotel_id") == hotel_id, capacity)
    cap_expr = cap_expr.otherwise(DEFAULT_CAPACITY)

    # Indicateurs hoteliers :
    # taux_annulation = annulations / reservations
    # adr (prix moyen par nuit vendue) = revenu / nuitees
    # taux_occupation = nuitees / capacite de l'hotel
    kpi = (
        grouped.withColumn("capacite_hotel", cap_expr)
        .withColumn(
            "taux_annulation",
            (col("nb_annulations") / col("nb_reservations")).cast("double"),
        )
        .withColumn(
            "adr",
            when(col("nuitees") > 0, col("revenu") / col("nuitees")).otherwise(None),
        )
        .withColumn(
            "taux_occupation",
            (col("nuitees") / col("capacite_hotel")).cast("double"),
        )
        .select(
            "date",
            "hotel_id",
            "channel",
            "nb_reservations",
            "nb_annulations",
            "taux_annulation",
            "revenu",
            "nuitees",
            "adr",
            "capacite_hotel",
            "taux_occupation",
        )
    )
    return kpi


def main() -> None:
    spark = build_spark_session("gold-kpi")

    # --- 1. Lecture de Silver ---
    silver_df = spark.read.format("delta").load(SILVER_PATH)

    # --- 2. Table detaillee cube_bookings (une ligne par reservation) ---
    cube_df = build_cube_bookings(silver_df)
    cube_df.write.format("delta").mode("overwrite").save(CUBE_BOOKINGS_PATH)
    print(f"cube_bookings ecrit dans {CUBE_BOOKINGS_PATH} : {cube_df.count()} lignes")

    # --- 3. Table agregee kpi_daily ---
    kpi_df = build_kpi_daily(cube_df)
    kpi_df.write.format("delta").mode("overwrite").save(KPI_DAILY_PATH)
    print(f"kpi_daily ecrit dans {KPI_DAILY_PATH} : {kpi_df.count()} lignes")

    # --- 4. Controles affiches dans les logs ---
    print("\nExemple kpi_daily (10 lignes) :")
    kpi_df.orderBy(col("date").desc()).show(10, truncate=False)

    max_occ = kpi_df.agg({"taux_occupation": "max"}).collect()[0][0]
    print(f"\ntaux_occupation max observe : {max_occ}")

    spark.stop()


if __name__ == "__main__":
    main()
