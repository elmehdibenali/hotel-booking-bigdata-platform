"""Logique métier partagée entre generate_history.py et live_simulator.py.

Règles de réalisme :
- 5 hôtels, 4 types de chambre, 5 canaux de vente.
- Prix par nuit dépendant du type de chambre, de la saison et d'un bruit aléatoire.
- Probabilité d'annulation = fonction logistique du délai de réservation,
  du canal, du prix total et de la durée du séjour.
"""

import math
import random
from dataclasses import dataclass, field
from datetime import date, timedelta

from faker import Faker

# --- Référentiel : hôtels, chambres, canaux de vente et statuts ---
HOTEL_IDS = [1, 2, 3, 4, 5]

ROOM_TYPES = ["single", "double", "suite", "family"]

# Prix de base par nuit, par type de chambre (avant effet saison/bruit).
BASE_PRICE_PER_NIGHT = {
    "single": 60.0,
    "double": 90.0,
    "suite": 180.0,
    "family": 140.0,
}

CHANNELS = ["direct", "booking", "expedia", "agence", "telephone"]

# Poids d'échantillonnage des canaux (les OTA dominent, comme dans la réalité).
CHANNEL_WEIGHTS = {
    "direct": 0.25,
    "booking": 0.30,
    "expedia": 0.20,
    "agence": 0.15,
    "telephone": 0.10,
}

# Multiplicateur de prix appliqué selon le canal (commission OTA répercutée).
CHANNEL_PRICE_MULTIPLIER = {
    "direct": 1.00,
    "booking": 1.08,
    "expedia": 1.10,
    "agence": 1.05,
    "telephone": 0.98,
}

STATUS_CONFIRMED = "confirmed"
STATUS_CHECKED_IN = "checked_in"
STATUS_CANCELLED = "cancelled"
STATUS_NO_SHOW = "no_show"

# Parmi les réservations non annulées, part des no_show (rare).
NO_SHOW_RATE_AMONG_NON_CANCELLED = 0.03


def is_high_season(d: date) -> bool:
    """Été (juin-août) et fêtes de fin d'année (20 déc - 5 jan) = haute saison."""
    if d.month in (6, 7, 8):
        return True
    if d.month == 12 and d.day >= 20:
        return True
    if d.month == 1 and d.day <= 5:
        return True
    return False


# Effet saison sur le prix : +35 % en haute saison, -10 % sinon.
def season_multiplier(d: date) -> float:
    return 1.35 if is_high_season(d) else 0.90


# Prix d'une nuit = prix de base x saison x canal x bruit aléatoire.
def price_per_night(room_type: str, check_in: date, channel: str, rng: random.Random) -> float:
    base = BASE_PRICE_PER_NIGHT[room_type]
    season = season_multiplier(check_in)
    channel_mult = CHANNEL_PRICE_MULTIPLIER[channel]
    noise = rng.gauss(1.0, 0.08)  # bruit aléatoire ~8%
    # Le bruit est borné pour éviter des prix aberrants.
    noise = max(0.6, min(1.4, noise))
    return round(base * season * channel_mult * noise, 2)


def cancellation_probability(
    lead_time_days: int, channel: str, price_total: float, nb_nights: int
) -> float:
    """Probabilité d'annulation via une fonction logistique.

    Facteurs (poids choisis pour cibler un taux global 20-35% sur l'ensemble
    de la distribution simulée) :
      - délai de réservation : plus long => plus de risque d'annulation.
      - canal : OTA/agence plus volatiles que direct/téléphone.
      - prix total : plus cher => légèrement plus de risque.
      - durée du séjour : séjours longs plus souvent modifiés/annulés.
    """
    # Biais du canal : positif = annule plus souvent, négatif = moins souvent.
    channel_bias = {
        "direct": -0.9,
        "telephone": -0.7,
        "agence": 0.1,
        "booking": 0.5,
        "expedia": 0.6,
    }[channel]

    # Score linéaire : plus z est grand, plus l'annulation est probable.
    z = (
        -1.85
        + 0.010 * lead_time_days
        + channel_bias
        + 0.0007 * price_total
        + 0.025 * nb_nights
    )
    # Fonction logistique : ramène le score entre 0 et 1.
    return 1.0 / (1.0 + math.exp(-z))


# Une réservation : mêmes champs que public.bookings, sans booking_id
# (attribué par PostgreSQL).
@dataclass
class Booking:
    hotel_id: int
    guest_name: str
    guest_email: str
    guest_phone: str
    room_type: str
    channel: str
    booking_date: date
    check_in: date
    check_out: date
    nb_guests: int
    price_total: float
    status: str
    updated_at: object = field(default=None)


# Tire une clé au hasard en respectant les poids du dictionnaire.
def weighted_choice(rng: random.Random, weights: dict) -> str:
    keys = list(weights.keys())
    probs = list(weights.values())
    return rng.choices(keys, weights=probs, k=1)[0]


def generate_booking(rng: random.Random, faker: Faker, today: date) -> Booking:
    """Génère une réservation réaliste dont booking_date <= today."""
    # --- 1. Hôtel, type de chambre et canal ---
    hotel_id = rng.choice(HOTEL_IDS)
    room_type = rng.choice(ROOM_TYPES)
    channel = weighted_choice(rng, CHANNEL_WEIGHTS)

    # --- 2. Dates : délai de réservation (365 jours max), arrivée, départ ---
    lead_time_days = int(abs(rng.gauss(25, 30)))
    lead_time_days = min(lead_time_days, 365)

    booking_date = today - timedelta(days=rng.randint(0, 730))
    check_in = booking_date + timedelta(days=lead_time_days)

    nb_nights = max(1, int(abs(rng.gauss(3, 2))) + 1)
    check_out = check_in + timedelta(days=nb_nights)

    # --- 3. Nombre de personnes et prix total ---
    nb_guests = rng.choices([1, 2, 3, 4], weights=[0.25, 0.45, 0.2, 0.1], k=1)[0]

    price_night = price_per_night(room_type, check_in, channel, rng)
    price_total = round(price_night * nb_nights, 2)

    # --- 4. Tirage de l'annulation selon sa probabilité ---
    cancel_p = cancellation_probability(lead_time_days, channel, price_total, nb_nights)
    is_cancelled = rng.random() < cancel_p

    # --- 5. Statut final ---
    # Non annulée : no_show (rare), checked_in si l'arrivée est passée,
    # sinon confirmed (séjour à venir).
    if is_cancelled:
        status = STATUS_CANCELLED
    elif rng.random() < NO_SHOW_RATE_AMONG_NON_CANCELLED:
        status = STATUS_NO_SHOW
    elif check_in <= today:
        status = STATUS_CHECKED_IN
    else:
        status = STATUS_CONFIRMED

    # --- 6. Réservation complète, avec un client fictif généré par Faker ---
    return Booking(
        hotel_id=hotel_id,
        guest_name=faker.name(),
        guest_email=faker.email(),
        guest_phone=faker.phone_number(),
        room_type=room_type,
        channel=channel,
        booking_date=booking_date,
        check_in=check_in,
        check_out=check_out,
        nb_guests=nb_guests,
        price_total=price_total,
        status=status,
    )
