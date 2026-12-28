"""Construction de la couche Silver à partir des deux sources Bronze.

- Unifie Bronze batch (CSV historique) et Bronze CDC (JSON Debezium brut).
- Pour le CDC : parse l'enveloppe Debezium, prend "after" pour les
  créations/mises à jour (op c/u) et "before" pour les suppressions (op d).
- Déduplique par booking_id (ligne la plus récente selon updated_at ; à
  égalité une suppression l'emporte, puis l'offset Kafka le plus grand),
  exclut les réservations supprimées.
- Masque la PII (guest_name/email/phone) par hash SHA-256 salé ; conserve
  seulement le domaine de l'email.
- Valide la qualité avec Great Expectations AVANT l'écriture : les lignes
  invalides vont en quarantaine, les valides en Silver. Un rapport JSON au
  format Great Expectations (liste de ExpectationValidationResult) est
  écrit dans lakehouse/reports.

Note d'implémentation : Great Expectations est appliqué sur un DataFrame
pandas (toPandas()), pas directement sur Spark, car l'API Spark de GE 0.18
nécessite un contexte de données complet (Data Context) peu adapté à un
script autonome. Le volume ici (dizaines/centaines de milliers de lignes)
reste raisonnable pour un passage par pandas ; en production sur un très
gros volume on validerait un échantillon ou on porterait les règles en
expressions Spark natives (ce que ce script fait déjà en partie pour la
règle de dates, convertie en colonne booléenne avant le passage à GE).

Usage (dans le conteneur spark) :
    spark-submit --packages io.delta:delta-spark_2.12:3.2.0,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
        apps/silver.py
"""

import base64
import json
import os
from datetime import datetime, timezone

import great_expectations as ge
from pyspark.sql import Window
from pyspark.sql.functions import (
    col,
    concat,
    date_add,
    from_json,
    lit,
    regexp_extract,
    row_number,
    sha2,
    to_date,
    to_timestamp,
    when,
)
from pyspark.sql.types import (
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from spark_session import LAKEHOUSE_ROOT, build_spark_session

# Tables lues (Bronze), tables écrites (Silver, quarantaine) et rapport qualité.
BRONZE_BATCH_PATH = f"{LAKEHOUSE_ROOT}/bronze/bookings_batch"
BRONZE_CDC_PATH = f"{LAKEHOUSE_ROOT}/bronze/bookings_cdc"
SILVER_PATH = f"{LAKEHOUSE_ROOT}/silver/bookings"
QUARANTINE_PATH = f"{LAKEHOUSE_ROOT}/quarantine/bookings"
REPORT_PATH = f"{LAKEHOUSE_ROOT}/reports/silver_quality_report.json"

# Valeur publique (visible dans le depot) : refusee hors mode demo.
DEV_SALT = "change-me-dev-salt"

# Le CSV historique n'a pas de booking_id : silver.py lui en attribue un dans une
# plage reservee, au-dessus de tous les ids PostgreSQL (BIGSERIAL, petits).
HISTORY_ID_OFFSET = 1_000_000_000

# Tri sur toutes les colonnes du CSV : l'id ne depend ni du partitionnement
# Spark ni de l'ordre de lecture (deux lignes a egalite sont identiques).
HISTORY_ORDER_COLUMNS = [
    "booking_date",
    "check_in",
    "check_out",
    "hotel_id",
    "guest_email",
    "guest_name",
    "guest_phone",
    "room_type",
    "channel",
    "nb_guests",
    "price_total",
    "status",
]

# Seuls statuts acceptés par le contrôle qualité.
ALLOWED_STATUSES = ["confirmed", "cancelled", "checked_in", "no_show"]

# Schéma d'une ligne "before"/"after" dans l'enveloppe Debezium (JSON sans
# schéma attaché : les dates sont des entiers = jours depuis epoch, et
# price_total (NUMERIC) est encodé en base64 (valeur non scalée) quand il
# n'est pas directement un nombre - voir decode_price ci-dessous.
ROW_STRUCT = StructType(
    [
        StructField("booking_id", LongType(), True),
        StructField("hotel_id", IntegerType(), True),
        StructField("guest_name", StringType(), True),
        StructField("guest_email", StringType(), True),
        StructField("guest_phone", StringType(), True),
        StructField("room_type", StringType(), True),
        StructField("channel", StringType(), True),
        StructField("booking_date", IntegerType(), True),
        StructField("check_in", IntegerType(), True),
        StructField("check_out", IntegerType(), True),
        StructField("nb_guests", IntegerType(), True),
        StructField("price_total", StringType(), True),
        StructField("status", StringType(), True),
        StructField("updated_at", StringType(), True),
    ]
)

# Enveloppe Debezium : état avant / après la modification, type d'opération
# (c = création, u = mise à jour, d = suppression) et date de l'événement.
ENVELOPE_SCHEMA = StructType(
    [
        StructField("before", ROW_STRUCT, True),
        StructField("after", ROW_STRUCT, True),
        StructField("op", StringType(), True),
        StructField("ts_ms", LongType(), True),
    ]
)


def get_pii_salt() -> str:
    """Retourne PII_SALT, ou arrete le job si le sel est absent ou public.

    ALLOW_DEV_SALT=1 (mode demo) autorise le sel de developpement.
    """
    salt = os.environ.get("PII_SALT", "")
    if salt.strip() and salt != DEV_SALT:
        return salt
    if os.environ.get("ALLOW_DEV_SALT") == "1":
        print("[AVERTISSEMENT] ALLOW_DEV_SALT=1 : sel de demo public, ne pas utiliser en production.")
        return DEV_SALT
    raise SystemExit(
        "ERREUR : PII_SALT n'est pas defini ou vaut la valeur par defaut. "
        "Definir un sel secret dans .env (voir .env.example), puis relancer "
        "`docker compose up -d spark`. Pour une demo uniquement : ALLOW_DEV_SALT=1."
    )


def decode_price(value):
    """Décode price_total : nombre direct, ou NUMERIC Debezium en base64
    (valeur non scalée, scale=2 pour NUMERIC(10,2))."""
    if value is None:
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        pass
    try:
        raw = base64.b64decode(value)
        unscaled = int.from_bytes(raw, byteorder="big", signed=True)
        return unscaled / 100.0
    except Exception:
        return None


# Source 1 : événements CDC de PostgreSQL, convertis en colonnes classiques.
def build_cdc_unified(spark):
    cdc_bronze = spark.read.format("delta").load(BRONZE_CDC_PATH)
    # Le message JSON brut est décodé selon ENVELOPE_SCHEMA.
    parsed = cdc_bronze.select(
        from_json(col("value"), ENVELOPE_SCHEMA).alias("parsed"),
        col("offset").alias("kafka_offset"),
    ).filter(col("parsed").isNotNull())

    is_delete = col("parsed.op") == lit("d")

    # Une suppression n'a pas d'état "after" : on lit alors "before".
    def field(name):
        return when(is_delete, col(f"parsed.before.{name}")).otherwise(
            col(f"parsed.after.{name}")
        )

    from pyspark.sql.functions import udf
    from pyspark.sql.types import DoubleType

    # UDF : permet d'appliquer la fonction Python decode_price à une colonne Spark.
    decode_price_udf = udf(decode_price, DoubleType())

    # Debezium envoie les dates en nombre de jours depuis cette date.
    epoch = to_date(lit("1970-01-01"))

    cdc_unified = parsed.select(
        field("booking_id").cast("long").alias("booking_id"),
        field("hotel_id").cast("int").alias("hotel_id"),
        field("guest_name").alias("guest_name"),
        field("guest_email").alias("guest_email"),
        field("guest_phone").alias("guest_phone"),
        field("room_type").alias("room_type"),
        field("channel").alias("channel"),
        date_add(epoch, field("booking_date").cast("int")).alias("booking_date"),
        date_add(epoch, field("check_in").cast("int")).alias("check_in"),
        date_add(epoch, field("check_out").cast("int")).alias("check_out"),
        field("nb_guests").cast("int").alias("nb_guests"),
        decode_price_udf(field("price_total")).alias("price_total"),
        field("status").alias("status"),
        to_timestamp(field("updated_at")).alias("updated_at"),
        is_delete.alias("is_deleted"),
        col("kafka_offset"),
        lit("cdc_kafka").alias("_source"),
    )
    return cdc_unified


# Source 2 : historique CSV, mis au même format que le CDC.
def build_batch_unified(spark):
    batch_bronze = spark.read.format("delta").load(BRONZE_BATCH_PATH)
    history_order = Window.orderBy(*HISTORY_ORDER_COLUMNS)
    batch_unified = batch_bronze.select(
        (row_number().over(history_order) + lit(HISTORY_ID_OFFSET))
        .cast("long")
        .alias("booking_id"),
        col("hotel_id"),
        col("guest_name"),
        col("guest_email"),
        col("guest_phone"),
        col("room_type"),
        col("channel"),
        col("booking_date"),
        col("check_in"),
        col("check_out"),
        col("nb_guests"),
        col("price_total"),
        col("status"),
        col("booking_date").cast("timestamp").alias("updated_at"),
        lit(False).alias("is_deleted"),
        lit(None).cast("long").alias("kafka_offset"),
        lit("csv_history").alias("_source"),
    )
    return batch_unified


# Pseudonymisation : les données personnelles sont remplacées par un hash
# SHA-256 salé, et les colonnes en clair sont supprimées.
def mask_pii(df, salt: str):
    return (
        df.withColumn("guest_name_hash", sha2(concat(col("guest_name"), lit(salt)), 256))
        .withColumn("guest_email_hash", sha2(concat(col("guest_email"), lit(salt)), 256))
        .withColumn(
            "guest_phone_hash",
            sha2(concat(col("guest_phone"), lit(salt)), 256),
        )
        .withColumn("guest_email_domain", regexp_extract(col("guest_email"), "@(.+)$", 1))
        .drop("guest_name", "guest_email", "guest_phone")
    )


def run_quality_checks(pdf):
    """Applique les règles Great Expectations et retourne (valid_idx, invalid_idx, results, reasons)."""
    ge_df = ge.from_pandas(pdf)

    # Règle de dates : colonne booléenne calculée en amont (plus robuste que
    # la dépendance au nom exact de l'expectation "pair" selon la version de GE).
    ge_df["_dates_valid"] = ge_df["check_out"] > ge_df["check_in"]

    # Les 7 règles de qualité. "COMPLETE" renvoie l'index de toutes les lignes
    # en erreur, nécessaire pour les mettre en quarantaine.
    rules = [
        ("booking_id_not_null", lambda: ge_df.expect_column_values_to_not_be_null(
            "booking_id", result_format="COMPLETE"
        )),
        ("booking_id_unique", lambda: ge_df.expect_column_values_to_be_unique(
            "booking_id", result_format="COMPLETE"
        )),
        ("price_total_not_null", lambda: ge_df.expect_column_values_to_not_be_null(
            "price_total", result_format="COMPLETE"
        )),
        ("price_total_positive", lambda: ge_df.expect_column_values_to_be_between(
            "price_total", min_value=0, strict_min=True, result_format="COMPLETE"
        )),
        ("check_out_after_check_in", lambda: ge_df.expect_column_values_to_be_in_set(
            "_dates_valid", [True], result_format="COMPLETE"
        )),
        ("status_in_allowed_set", lambda: ge_df.expect_column_values_to_be_in_set(
            "status", ALLOWED_STATUSES, result_format="COMPLETE"
        )),
        ("nb_guests_at_least_one", lambda: ge_df.expect_column_values_to_be_between(
            "nb_guests", min_value=1, result_format="COMPLETE"
        )),
    ]

    # Exécute chaque règle et retient les lignes qui ne la respectent pas.
    results = []
    invalid_idx_by_rule: dict = {}
    for rule_name, fn in rules:
        res = fn()
        res_dict = res.to_json_dict()
        results.append({"rule": rule_name, **res_dict})
        if not res.success:
            unexpected_idx = res.result.get("unexpected_index_list") or []
            invalid_idx_by_rule[rule_name] = set(unexpected_idx)

    # Une ligne est invalide dès qu'elle échoue à au moins une règle.
    invalid_idx: set = set()
    for idx_set in invalid_idx_by_rule.values():
        invalid_idx |= idx_set

    # Pour chaque ligne invalide, liste des règles non respectées.
    reasons = {}
    for idx in invalid_idx:
        failed_rules = [r for r, s in invalid_idx_by_rule.items() if idx in s]
        reasons[idx] = ",".join(failed_rules)

    valid_idx = [i for i in pdf.index if i not in invalid_idx]
    return valid_idx, sorted(invalid_idx), results, reasons


def main() -> None:
    salt = get_pii_salt()  # avant Spark : echoue tout de suite si le sel manque

    spark = build_spark_session("silver")

    # --- 1. Lecture et réunion des deux sources Bronze ---
    cdc_unified = build_cdc_unified(spark)
    batch_unified = build_batch_unified(spark)
    unioned = batch_unified.unionByName(cdc_unified)

    # --- 2. Déduplication : une seule ligne par booking_id ---
    # Un DELETE Debezium porte l'etat "before", donc le meme updated_at que la
    # derniere version de la ligne : a egalite, la suppression doit gagner
    # (droit a l'effacement), puis l'evenement Kafka le plus recent.
    window = Window.partitionBy("booking_id").orderBy(
        col("updated_at").desc(),
        col("is_deleted").desc(),
        col("kafka_offset").desc_nulls_last(),
    )
    deduped = (
        unioned.withColumn("_rk", row_number().over(window))
        .filter(col("_rk") == 1)
        .drop("_rk")
    )

    # --- 3. Retrait des réservations supprimées ---
    active = deduped.filter(col("is_deleted") == False).drop(  # noqa: E712
        "is_deleted", "kafka_offset"
    )

    # --- 4. Masquage des données personnelles ---
    masked = mask_pii(active, salt)

    # --- 5. Contrôle qualité (Great Expectations, sur un DataFrame pandas) ---
    pdf = masked.toPandas()
    total_rows = len(pdf)

    valid_idx, invalid_idx, ge_results, reasons = run_quality_checks(pdf)

    # --- 6. Séparation des lignes valides et invalides (avec le motif du rejet) ---
    valid_pdf = pdf.loc[valid_idx].drop(columns=["_dates_valid"], errors="ignore")
    invalid_pdf = pdf.loc[invalid_idx].drop(columns=["_dates_valid"], errors="ignore").copy()
    invalid_pdf["quarantine_reasons"] = [reasons.get(i, "") for i in invalid_idx]

    valid_df = spark.createDataFrame(valid_pdf) if len(valid_pdf) else None
    invalid_df = spark.createDataFrame(invalid_pdf) if len(invalid_pdf) else None

    # --- 7. Écriture : valides -> Silver, invalides -> quarantaine ---
    if valid_df is not None:
        valid_df.write.format("delta").mode("overwrite").save(SILVER_PATH)
    if invalid_df is not None:
        invalid_df.write.format("delta").mode("overwrite").save(QUARANTINE_PATH)

    # --- 8. Rapport qualité JSON : résumé par règle + résultats détaillés ---
    rule_summary = {}
    for item in ge_results:
        rule = item["rule"]
        result = item.get("result", {})
        rule_summary[rule] = {
            "success": item.get("success"),
            "element_count": result.get("element_count"),
            "unexpected_count": result.get("unexpected_count"),
        }

    report = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "total_rows": total_rows,
        "valid_rows": len(valid_pdf),
        "quarantined_rows": len(invalid_pdf),
        "rule_summary": rule_summary,
        "great_expectations_results": ge_results,
    }

    os.makedirs(os.path.dirname(REPORT_PATH), exist_ok=True)
    with open(REPORT_PATH, "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2, default=str)

    # --- 9. Bilan affiché dans les logs ---
    print(f"Lignes totales (après dédup, hors supprimées) : {total_rows}")
    print(f"Lignes valides -> Silver      : {len(valid_pdf)}")
    print(f"Lignes en quarantaine         : {len(invalid_pdf)}")
    print(f"Rapport qualité écrit dans    : {REPORT_PATH}")

    spark.stop()


if __name__ == "__main__":
    main()
