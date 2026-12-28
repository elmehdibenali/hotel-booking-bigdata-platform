"""Genere le catalogue de donnees (governance/catalog.md et catalog.json) a
partir des schemas Delta REELS (pas d'une documentation ecrite a la main qui
pourrait diverger du code).

Usage (dans le conteneur spark) :
    spark-submit --packages io.delta:delta-spark_2.12:3.2.0 catalog.py
"""

import json
import os

from spark_session import LAKEHOUSE_ROOT, build_spark_session

# Fichiers generes, dans le dossier governance/ du projet.
OUTPUT_DIR = "/opt/bitnami/spark/governance"
CATALOG_MD = os.path.join(OUTPUT_DIR, "catalog.md")
CATALOG_JSON = os.path.join(OUTPUT_DIR, "catalog.json")

# Metadonnees de gouvernance par table : pas deductibles du schema Delta seul.
TABLES = [
    {
        "name": "bronze.bookings_batch",
        "path": f"{LAKEHOUSE_ROOT}/bronze/bookings_batch",
        "layer": "Bronze",
        "owner": "Data Engineering",
        "source": "CSV historique (simulator/generate_history.py)",
    },
    {
        "name": "bronze.bookings_cdc",
        "path": f"{LAKEHOUSE_ROOT}/bronze/bookings_cdc",
        "layer": "Bronze",
        "owner": "Data Engineering",
        "source": "Kafka CDC (Debezium -> PostgreSQL public.bookings)",
    },
    {
        "name": "silver.bookings",
        "path": f"{LAKEHOUSE_ROOT}/silver/bookings",
        "layer": "Silver",
        "owner": "Data Engineering",
        "source": "Bronze (batch + CDC), unifie/deduplique/masque",
    },
    {
        "name": "gold.cube_bookings",
        "path": f"{LAKEHOUSE_ROOT}/gold/cube_bookings",
        "layer": "Gold",
        "owner": "Data Analytics",
        "source": "silver.bookings",
    },
    {
        "name": "gold.kpi_daily",
        "path": f"{LAKEHOUSE_ROOT}/gold/kpi_daily",
        "layer": "Gold",
        "owner": "Data Analytics",
        "source": "gold.cube_bookings",
    },
    {
        "name": "gold.features_ml",
        "path": f"{LAKEHOUSE_ROOT}/gold/features_ml",
        "layer": "Gold / ML",
        "owner": "Data Science",
        "source": "silver.bookings",
    },
    {
        "name": "gold.predictions",
        "path": f"{LAKEHOUSE_ROOT}/gold/predictions",
        "layer": "Gold / ML",
        "owner": "Data Science",
        "source": "gold.features_ml + modele MLflow 'cancellation_model'",
    },
]

# Colonnes PII connues et leur traitement. Toute colonne non listee ici est
# consideree non-PII par defaut.
PII_COLUMNS = {
    "guest_name": "PII en clair (Bronze uniquement) -> hachee en Silver (SHA-256 sale, sel=PII_SALT)",
    "guest_email": "PII en clair (Bronze uniquement) -> hachee en Silver (SHA-256 sale, sel=PII_SALT) ; seul le domaine est conserve en clair",
    "guest_phone": "PII en clair (Bronze uniquement) -> hachee en Silver (SHA-256 sale, sel=PII_SALT)",
}

# Description en clair de chaque colonne, reprise dans le catalogue.
COLUMN_DESCRIPTIONS = {
    "booking_id": "Identifiant de la reservation (cle metier, PostgreSQL BIGSERIAL)",
    "hotel_id": "Identifiant de l'hotel (1 a 5)",
    "guest_name": "Nom du client",
    "guest_email": "Email du client",
    "guest_phone": "Telephone du client",
    "guest_name_hash": "Hash SHA-256 sale du nom du client (pseudonymise, pas reversible)",
    "guest_email_hash": "Hash SHA-256 sale de l'email du client (pseudonymise, pas reversible)",
    "guest_phone_hash": "Hash SHA-256 sale du telephone du client (pseudonymise, pas reversible)",
    "guest_email_domain": "Domaine de l'email (ex: gmail.com), conserve en clair pour l'analyse par fournisseur",
    "room_type": "Type de chambre (single/double/suite/family)",
    "channel": "Canal de vente (direct/booking/expedia/agence/telephone)",
    "booking_date": "Date a laquelle la reservation a ete passee",
    "check_in": "Date d'arrivee",
    "check_out": "Date de depart",
    "nb_guests": "Nombre de personnes",
    "price_total": "Montant total de la reservation (EUR)",
    "status": "Statut (confirmed/cancelled/checked_in/no_show)",
    "updated_at": "Horodatage de derniere modification (source PostgreSQL)",
    "ingestion_ts": "Horodatage technique d'ingestion dans le lakehouse",
    "source": "Origine de la ligne (csv_history / cdc_kafka)",
    "value": "Message Debezium brut (JSON), tel que recu du topic Kafka",
    "topic": "Topic Kafka d'origine",
    "partition": "Partition Kafka d'origine",
    "offset": "Offset Kafka du message",
    "kafka_timestamp": "Horodatage du message cote Kafka",
    "is_deleted": "True si la ligne correspond a un DELETE CDC (op=d)",
    "_source": "Origine de la ligne apres unification Silver (csv_history / cdc_kafka)",
    "nights": "Nombre de nuits du sejour (check_out - check_in)",
    "is_cancelled": "1 si la reservation est annulee, 0 sinon",
    "checkin_year": "Annee de la date d'arrivee (dimension cube)",
    "checkin_month": "Mois de la date d'arrivee (dimension cube / feature ML)",
    "checkin_year_month": "Annee-mois de la date d'arrivee (ex: 2026-06)",
    "date": "Date de sejour (check-in) utilisee comme grain du KPI journalier",
    "nb_reservations": "Nombre de reservations sur le grain (date, hotel, canal)",
    "nb_annulations": "Nombre de reservations annulees sur le grain",
    "taux_annulation": "nb_annulations / nb_reservations",
    "revenu": "Revenu total (hors reservations annulees)",
    "nuitees": "Nombre total de nuitees vendues (hors annulees)",
    "adr": "Average Daily Rate = revenu / nuitees",
    "capacite_hotel": "Capacite (nombre de chambres) de l'hotel, configurable",
    "taux_occupation": "nuitees / (capacite_hotel * jours)",
    "lead_time_days": "Delai en jours entre la reservation et l'arrivee (feature ML)",
    "price_per_night": "Prix moyen par nuit (feature ML)",
    "booking_month": "Mois de la reservation (feature ML)",
    "booking_dow": "Jour de la semaine de la reservation (feature ML)",
    "is_resolved": "True si l'issue de la reservation est connue (annulee/terminee), False si future (a scorer)",
    "probabilite_annulation": "Probabilite predite d'annulation (modele cancellation_model)",
    "prediction_annulation": "Classe predite (0/1) au seuil par defaut du modele",
    "model_version": "Version du modele MLflow utilisee pour le scoring",
    "scored_at": "Horodatage du scoring",
}


# Retourne (est une PII ?, traitement applique, description) pour une colonne.
def describe_column(name: str):
    is_pii = name in PII_COLUMNS
    treatment = PII_COLUMNS.get(name, "")
    description = COLUMN_DESCRIPTIONS.get(name, "non documente")
    return is_pii, treatment, description


def main() -> None:
    spark = build_spark_session("catalog")

    # --- 1. Lecture du schema reel de chaque table : une entree par colonne ---
    entries = []
    for table in TABLES:
        try:
            df = spark.read.format("delta").load(table["path"])
        except Exception as exc:  # noqa: BLE001
            print(f"[AVERTISSEMENT] table {table['name']} illisible ({exc}) -- ignoree")
            continue

        for field in df.schema.fields:
            is_pii, treatment, description = describe_column(field.name)
            entries.append(
                {
                    "table": table["name"],
                    "layer": table["layer"],
                    "owner": table["owner"],
                    "source": table["source"],
                    "column": field.name,
                    "type": field.dataType.simpleString(),
                    "description": description,
                    "is_pii": is_pii,
                    "pii_treatment": treatment,
                }
            )

    # --- 2. Ecriture du catalogue en JSON (lisible par un programme) ---
    os.makedirs(OUTPUT_DIR, exist_ok=True)

    with open(CATALOG_JSON, "w", encoding="utf-8") as f:
        json.dump(entries, f, indent=2, ensure_ascii=False)

    # --- 3. Ecriture du meme catalogue en Markdown (lisible par un humain) ---
    lines = [
        "# Catalogue de donnees",
        "",
        "Genere automatiquement par `spark/catalog.py` a partir des schemas",
        "Delta reels du lakehouse. Ne pas editer a la main : relancer le script.",
        "",
        "| Table | Couche | Colonne | Type | PII | Traitement PII | Description | Proprietaire | Source |",
        "|---|---|---|---|---|---|---|---|---|",
    ]
    for e in entries:
        pii_mark = "OUI" if e["is_pii"] else "non"
        lines.append(
            f"| {e['table']} | {e['layer']} | {e['column']} | {e['type']} | {pii_mark} "
            f"| {e['pii_treatment']} | {e['description']} | {e['owner']} | {e['source']} |"
        )

    with open(CATALOG_MD, "w", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")

    # --- 4. Bilan affiche dans les logs ---
    print(f"Catalogue genere : {len(entries)} lignes (colonnes x tables)")
    print(f"  -> {CATALOG_MD}")
    print(f"  -> {CATALOG_JSON}")
    print("\nExemple (5 premieres lignes) :")
    for e in entries[:5]:
        print(e)

    spark.stop()


if __name__ == "__main__":
    main()
