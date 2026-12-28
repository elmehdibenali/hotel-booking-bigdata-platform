"""Demo de requetes Spark SQL CUBE / ROLLUP sur lakehouse/gold/cube_bookings.

Usage (dans le conteneur spark) :
    spark-submit --packages io.delta:delta-spark_2.12:3.2.0 cube_demo.py
"""

from spark_session import LAKEHOUSE_ROOT, build_spark_session

CUBE_BOOKINGS_PATH = f"{LAKEHOUSE_ROOT}/gold/cube_bookings"


def main() -> None:
    spark = build_spark_session("cube-demo")

    # Charge la table Gold et la rend interrogeable en SQL sous le nom cube_bookings.
    cube_df = spark.read.format("delta").load(CUBE_BOOKINGS_PATH)
    cube_df.createOrReplaceTempView("cube_bookings")

    print("=" * 80)
    # ROLLUP : sous-totaux hierarchiques (mois + hotel, puis mois, puis total).
    # Dans le resultat, NULL signifie "toutes les valeurs" de la colonne.
    print("Exemple 1 : ROLLUP mois de sejour -> hotel (revenu et nb reservations)")
    print("=" * 80)
    spark.sql(
        """
        SELECT
            checkin_year_month,
            hotel_id,
            COUNT(*) AS nb_reservations,
            SUM(CASE WHEN is_cancelled = 0 THEN price_total ELSE 0 END) AS revenu
        FROM cube_bookings
        GROUP BY ROLLUP(checkin_year_month, hotel_id)
        ORDER BY checkin_year_month, hotel_id
        """
    ).show(20, truncate=False)

    print("=" * 80)
    # CUBE : totaux pour toutes les combinaisons (hotel + canal, hotel, canal, total).
    print("Exemple 2 : CUBE hotel x canal (nb reservations, taux d'annulation)")
    print("=" * 80)
    spark.sql(
        """
        SELECT
            hotel_id,
            channel,
            COUNT(*) AS nb_reservations,
            ROUND(AVG(is_cancelled), 3) AS taux_annulation
        FROM cube_bookings
        GROUP BY CUBE(hotel_id, channel)
        ORDER BY hotel_id, channel
        """
    ).show(40, truncate=False)

    print("=" * 80)
    # Meme principe avec le canal et le type de chambre.
    print("Exemple 3 : CUBE canal x type de chambre (revenu moyen par reservation)")
    print("=" * 80)
    spark.sql(
        """
        SELECT
            channel,
            room_type,
            COUNT(*) AS nb_reservations,
            ROUND(AVG(price_total), 2) AS prix_moyen
        FROM cube_bookings
        GROUP BY CUBE(channel, room_type)
        ORDER BY channel, room_type
        """
    ).show(40, truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()
