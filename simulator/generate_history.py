"""Génère un historique de réservations réaliste au format CSV.

Usage:
    uv run generate_history.py --rows 100000 --seed 42 --output ../data/bookings_history.csv
"""

import argparse
import csv
import random
import sys
from collections import defaultdict
from datetime import date

from faker import Faker

from common import Booking, generate_booking

# Colonnes du CSV, dans l'ordre attendu par spark/bronze_batch.py.
COLUMNS = [
    "hotel_id",
    "guest_name",
    "guest_email",
    "guest_phone",
    "room_type",
    "channel",
    "booking_date",
    "check_in",
    "check_out",
    "nb_guests",
    "price_total",
    "status",
]


# Convertit une réservation en ligne CSV (dates au format AAAA-MM-JJ).
def booking_to_row(b: Booking) -> list:
    return [
        b.hotel_id,
        b.guest_name,
        b.guest_email,
        b.guest_phone,
        b.room_type,
        b.channel,
        b.booking_date.isoformat(),
        b.check_in.isoformat(),
        b.check_out.isoformat(),
        b.nb_guests,
        b.price_total,
        b.status,
    ]


# Classe le délai de réservation par tranche, pour les statistiques affichées.
def lead_time_bucket(booking: Booking) -> str:
    days = (booking.check_in - booking.booking_date).days
    if days <= 7:
        return "0-7j"
    if days <= 30:
        return "8-30j"
    if days <= 90:
        return "31-90j"
    return "90j+"


def main() -> None:
    # Force l'UTF-8 pour afficher les accents sous Windows.
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    # --- 1. Options de la ligne de commande ---
    parser = argparse.ArgumentParser(description="Génère l'historique de réservations.")
    parser.add_argument("--rows", type=int, default=100_000)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--output", type=str, default="../data/bookings_history.csv")
    args = parser.parse_args()

    # --- 2. Générateurs aléatoires initialisés avec la graine (seed) ---
    # Même graine et même jour = mêmes données (les dates partent d'aujourd'hui).
    rng = random.Random(args.seed)
    faker = Faker("fr_FR")
    faker.seed_instance(args.seed)
    today = date.today()

    # --- 3. Génération des réservations en mémoire ---
    bookings: list[Booking] = []
    for _ in range(args.rows):
        bookings.append(generate_booking(rng, faker, today))

    # --- 4. Écriture du fichier CSV ---
    with open(args.output, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(COLUMNS)
        for b in bookings:
            writer.writerow(booking_to_row(b))

    # --- 5. Statistiques globales, pour vérifier que les données sont réalistes ---
    total = len(bookings)
    nb_cancelled = sum(1 for b in bookings if b.status == "cancelled")
    cancel_rate = nb_cancelled / total if total else 0.0
    avg_price_per_night = sum(
        b.price_total / max(1, (b.check_out - b.check_in).days) for b in bookings
    ) / total

    print(f"Lignes générées      : {total}")
    print(f"Taux d'annulation    : {cancel_rate:.2%}")
    print(f"Revenu moyen / nuit   : {avg_price_per_night:.2f} EUR")

    # Taux d'annulation par canal
    by_channel_total: dict = defaultdict(int)
    by_channel_cancel: dict = defaultdict(int)
    for b in bookings:
        by_channel_total[b.channel] += 1
        if b.status == "cancelled":
            by_channel_cancel[b.channel] += 1

    print("\nTaux d'annulation par canal :")
    for channel in sorted(by_channel_total):
        t = by_channel_total[channel]
        c = by_channel_cancel[channel]
        print(f"  {channel:<10} : {c / t:.2%} ({c}/{t})")

    # Taux d'annulation par tranche de délai de réservation
    by_bucket_total: dict = defaultdict(int)
    by_bucket_cancel: dict = defaultdict(int)
    for b in bookings:
        bucket = lead_time_bucket(b)
        by_bucket_total[bucket] += 1
        if b.status == "cancelled":
            by_bucket_cancel[bucket] += 1

    print("\nTaux d'annulation par délai de réservation :")
    for bucket in ["0-7j", "8-30j", "31-90j", "90j+"]:
        t = by_bucket_total.get(bucket, 0)
        c = by_bucket_cancel.get(bucket, 0)
        if t:
            print(f"  {bucket:<8} : {c / t:.2%} ({c}/{t})")

    # Aperçu du fichier : l'en-tête et les 5 premières lignes.
    print("\n5 premières lignes :")
    with open(args.output, "r", encoding="utf-8") as f:
        for i, line in enumerate(f):
            if i > 5:
                break
            print(line.rstrip())


if __name__ == "__main__":
    main()
