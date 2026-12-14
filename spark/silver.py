"""Construction de la couche Silver à partir des deux sources Bronze.

- Unifie Bronze batch (CSV historique) et Bronze CDC (JSON Debezium brut).
- Pour le CDC : parse l'enveloppe Debezium, prend "after" pour les
  créations/mises à jour (op c/u) et "before" pour les suppressions (op d).
- Déduplique par booking_id (ligne la plus récente selon updated_at),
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
    monotonically_increasing_id,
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

BRONZE_BATCH_PATH = f"{LAKEHOUSE_ROOT}/bronze/bookings_batch"
BRONZE_CDC_PATH = f"{LAKEHOUSE_ROOT}/bronze/bookings_cdc"
SILVER_PATH = f"{LAKEHOUSE_ROOT}/silver/bookings"
QUARANTINE_PATH = f"{LAKEHOUSE_ROOT}/quarantine/bookings"
REPORT_PATH = f"{LAKEHOUSE_ROOT}/reports/silver_quality_report.json"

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

ENVELOPE_SCHEMA = StructType(
    [
        StructField("before", ROW_STRUCT, True),
        StructField("after", ROW_STRUCT, True),
        StructField("op", StringType(), True),
        StructField("ts_ms", LongType(), True),
    ]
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


def build_cdc_unified(spark):
    cdc_bronze = spark.read.format("delta").load(BRONZE_CDC_PATH)
    parsed = cdc_bronze.select(
        from_json(col("value"), ENVELOPE_SCHEMA).alias("parsed")
    ).filter(col("parsed").isNotNull())

    is_delete = col("parsed.op") == lit("d")

    def field(name):
        return when(is_delete, col(f"parsed.before.{name}")).otherwise(
            col(f"parsed.after.{name}")
        )

    from pyspark.sql.functions import udf
    from pyspark.sql.types import DoubleType

    decode_price_udf = udf(decode_price, DoubleType())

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
        lit("cdc_kafka").alias("_source"),
    )
    return cdc_unified


def build_batch_unified(spark):
    batch_bronze = spark.read.format("delta").load(BRONZE_BATCH_PATH)
    batch_unified = batch_bronze.select(
        (-(monotonically_increasing_id() + 1)).alias("booking_id"),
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
        lit("csv_history").alias("_source"),
    )
    return batch_unified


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

    results = []
    invalid_idx_by_rule: dict = {}
    for rule_name, fn in rules:
        res = fn()
        res_dict = res.to_json_dict()
        results.append({"rule": rule_name, **res_dict})
        if not res.success:
            unexpected_idx = res.result.get("unexpected_index_list") or []
            invalid_idx_by_rule[rule_name] = set(unexpected_idx)

    invalid_idx: set = set()
    for idx_set in invalid_idx_by_rule.values():
        invalid_idx |= idx_set

    reasons = {}
    for idx in invalid_idx:
        failed_rules = [r for r, s in invalid_idx_by_rule.items() if idx in s]
        reasons[idx] = ",".join(failed_rules)

    valid_idx = [i for i in pdf.index if i not in invalid_idx]
    return valid_idx, sorted(invalid_idx), results, reasons


def main() -> None:
    spark = build_spark_session("silver")

    cdc_unified = build_cdc_unified(spark)
    batch_unified = build_batch_unified(spark)
    unioned = batch_unified.unionByName(cdc_unified)

    window = Window.partitionBy("booking_id").orderBy(col("updated_at").desc())
    deduped = (
        unioned.withColumn("_rk", row_number().over(window))
        .filter(col("_rk") == 1)
        .drop("_rk")
    )

    active = deduped.filter(col("is_deleted") == False).drop(  # noqa: E712
        "is_deleted"
    )

    salt = os.environ.get("PII_SALT", "change-me-dev-salt")
    masked = mask_pii(active, salt)

    pdf = masked.toPandas()
    total_rows = len(pdf)

    valid_idx, invalid_idx, ge_results, reasons = run_quality_checks(pdf)

    valid_pdf = pdf.loc[valid_idx].drop(columns=["_dates_valid"], errors="ignore")
    invalid_pdf = pdf.loc[invalid_idx].drop(columns=["_dates_valid"], errors="ignore").copy()
    invalid_pdf["quarantine_reasons"] = [reasons.get(i, "") for i in invalid_idx]

    valid_df = spark.createDataFrame(valid_pdf) if len(valid_pdf) else None
    invalid_df = spark.createDataFrame(invalid_pdf) if len(invalid_pdf) else None

    if valid_df is not None:
        valid_df.write.format("delta").mode("overwrite").save(SILVER_PATH)
    if invalid_df is not None:
        invalid_df.write.format("delta").mode("overwrite").save(QUARANTINE_PATH)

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

    print(f"Lignes totales (après dédup, hors supprimées) : {total_rows}")
    print(f"Lignes valides -> Silver      : {len(valid_pdf)}")
    print(f"Lignes en quarantaine         : {len(invalid_pdf)}")
    print(f"Rapport qualité écrit dans    : {REPORT_PATH}")

    spark.stop()


if __name__ == "__main__":
    main()
