"""Alimente PostgreSQL en continu pour simuler un flux de réservations réel.

Usage:
    uv run live_simulator.py --rate 2 --seed 42 --duration 30

Connexion via variables d'environnement :
    PGHOST (défaut localhost), PGPORT (défaut 5432), PGUSER (défaut hotel),
    PGPASSWORD (défaut hotel), PGDATABASE (défaut hotel_db).
"""

import argparse
import os
import random
import sys
import time
from datetime import date, datetime, timedelta, timezone

import psycopg
from faker import Faker

from common import generate_booking

# Requête paramétrée (%s) : évite les injections SQL et gère les types.
INSERT_SQL = """
INSERT INTO public.bookings
    (hotel_id, guest_name, guest_email, guest_phone, room_type, channel,
     booking_date, check_in, check_out, nb_guests, price_total, status)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
RETURNING booking_id;
"""


# Paramètres de connexion, surchargeables par variables d'environnement.
def connection_params() -> dict:
    return {
        "host": os.environ.get("PGHOST", "localhost"),
        "port": os.environ.get("PGPORT", "5432"),
        "user": os.environ.get("PGUSER", "hotel"),
        "password": os.environ.get("PGPASSWORD", "hotel"),
        "dbname": os.environ.get("PGDATABASE", "hotel_db"),
    }


# Ajoute une nouvelle réservation -> événement CDC "c" (create).
def do_insert(conn: psycopg.Connection, rng: random.Random, faker: Faker) -> int:
    booking = generate_booking(rng, faker, date.today())
    with conn.cursor() as cur:
        cur.execute(
            INSERT_SQL,
            (
                booking.hotel_id,
                booking.guest_name,
                booking.guest_email,
                booking.guest_phone,
                booking.room_type,
                booking.channel,
                booking.booking_date,
                booking.check_in,
                booking.check_out,
                booking.nb_guests,
                booking.price_total,
                booking.status,
            ),
        )
        booking_id = cur.fetchone()[0]
    conn.commit()
    print(
        f"[INSERT] booking_id={booking_id} hotel={booking.hotel_id} "
        f"channel={booking.channel} status={booking.status} "
        f"price_total={booking.price_total}"
    )
    return booking_id


# Choisit au hasard une réservation déjà en base (None si la table est vide).
def pick_existing_booking_id(conn: psycopg.Connection, rng: random.Random) -> int | None:
    with conn.cursor() as cur:
        cur.execute(
            "SELECT booking_id FROM public.bookings ORDER BY random() LIMIT 1;"
        )
        row = cur.fetchone()
    return row[0] if row else None


# Modifie une réservation existante -> événement CDC "u" (update).
def do_update(conn: psycopg.Connection, rng: random.Random) -> None:
    booking_id = pick_existing_booking_id(conn, rng)
    if booking_id is None:
        print("[UPDATE] ignoré : aucune réservation en base")
        return

    # Type de modification : annulation 45 %, arrivée 30 %, no-show 10 %, dates 15 %.
    kind = rng.choices(
        ["cancel", "check_in", "no_show", "date_change"],
        weights=[0.45, 0.30, 0.10, 0.15],
        k=1,
    )[0]

    now = datetime.now(timezone.utc)

    # updated_at est mis à jour à chaque fois : Silver s'en sert pour garder la
    # dernière version.
    if kind == "cancel":
        sql = "UPDATE public.bookings SET status = 'cancelled', updated_at = %s WHERE booking_id = %s;"
        params = (now, booking_id)
        detail = "status -> cancelled"
    elif kind == "check_in":
        sql = "UPDATE public.bookings SET status = 'checked_in', updated_at = %s WHERE booking_id = %s;"
        params = (now, booking_id)
        detail = "status -> checked_in"
    elif kind == "no_show":
        sql = "UPDATE public.bookings SET status = 'no_show', updated_at = %s WHERE booking_id = %s;"
        params = (now, booking_id)
        detail = "status -> no_show"
    else:
        shift = rng.randint(-3, 5)
        sql = (
            "UPDATE public.bookings SET check_in = check_in + %s, "
            "check_out = check_out + %s, updated_at = %s WHERE booking_id = %s;"
        )
        params = (timedelta(days=shift), timedelta(days=shift), now, booking_id)
        detail = f"dates décalées de {shift:+d}j"

    with conn.cursor() as cur:
        cur.execute(sql, params)
    conn.commit()
    print(f"[UPDATE] booking_id={booking_id} {detail}")


# Supprime une réservation -> événement CDC "d" (delete).
def do_delete(conn: psycopg.Connection, rng: random.Random) -> None:
    booking_id = pick_existing_booking_id(conn, rng)
    if booking_id is None:
        print("[DELETE] ignoré : aucune réservation en base")
        return
    with conn.cursor() as cur:
        cur.execute("DELETE FROM public.bookings WHERE booking_id = %s;", (booking_id,))
    conn.commit()
    print(f"[DELETE] booking_id={booking_id}")


def main() -> None:
    # Force l'UTF-8 pour afficher les accents sous Windows.
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    # --- 1. Options de la ligne de commande ---
    parser = argparse.ArgumentParser(description="Simulateur temps réel de réservations.")
    parser.add_argument("--rate", type=float, default=2.0, help="événements par seconde")
    parser.add_argument("--seed", type=int, default=None)
    parser.add_argument("--duration", type=float, default=None, help="durée en secondes")
    args = parser.parse_args()

    # --- 2. Générateurs aléatoires (reproductibles si --seed est donné) ---
    rng = random.Random(args.seed)
    faker = Faker("fr_FR")
    if args.seed is not None:
        faker.seed_instance(args.seed)

    # Pause entre deux opérations pour respecter le débit demandé.
    interval = 1.0 / args.rate if args.rate > 0 else 1.0
    start = time.monotonic()

    # --- 3. Connexion, puis boucle d'envoi des opérations ---
    with psycopg.connect(**connection_params(), autocommit=False) as conn:
        print(f"Connecté à PostgreSQL. Débit cible : {args.rate} événements/s.")
        count = 0
        try:
            while True:
                # Arrêt automatique une fois la durée atteinte.
                if args.duration is not None and (time.monotonic() - start) >= args.duration:
                    break

                # Répartition : 70 % insertions, 27 % modifications, 3 % suppressions.
                op = rng.choices(["insert", "update", "delete"], weights=[0.70, 0.27, 0.03], k=1)[0]
                try:
                    if op == "insert":
                        do_insert(conn, rng, faker)
                    elif op == "update":
                        do_update(conn, rng)
                    else:
                        do_delete(conn, rng)
                except Exception as exc:  # noqa: BLE001
                    # Une erreur annule l'opération en cours sans arrêter le simulateur.
                    conn.rollback()
                    print(f"[ERREUR] {exc}")

                count += 1
                time.sleep(interval)
        except KeyboardInterrupt:
            print("\nArrêt demandé (Ctrl+C).")

        print(f"Total d'opérations exécutées : {count}")


if __name__ == "__main__":
    main()
