"""Score les reservations futures / non terminees avec le modele enregistre.

Charge la derniere version de "cancellation_model" depuis le MLflow Model
Registry, l'applique a lakehouse/gold/features_ml (lignes is_resolved=False,
c'est-a-dire les reservations encore "confirmed", donc futures et dont
l'issue n'est pas connue) et ecrit lakehouse/gold/predictions.

Usage (dans le conteneur spark) :
    spark-submit --packages io.delta:delta-spark_2.12:3.2.0 score.py
"""

import os

import mlflow
import mlflow.spark
from mlflow.tracking import MlflowClient
from pyspark.ml.functions import vector_to_array
from pyspark.sql.functions import col, current_timestamp, lit

from spark_session import LAKEHOUSE_ROOT, build_spark_session

# Table lue, table ecrite, et nom du modele dans le registre MLflow.
FEATURES_PATH = f"{LAKEHOUSE_ROOT}/gold/features_ml"
PREDICTIONS_PATH = f"{LAKEHOUSE_ROOT}/gold/predictions"
REGISTRY_MODEL_NAME = "cancellation_model"


def main() -> None:
    # --- 1. Recherche du modele a utiliser ---
    # On prend la version la plus recente enregistree par train_model.py.
    tracking_uri = os.environ.get("MLFLOW_TRACKING_URI", "http://mlflow:5000")
    mlflow.set_tracking_uri(tracking_uri)

    client = MlflowClient()
    versions = client.search_model_versions(f"name='{REGISTRY_MODEL_NAME}'")
    latest_version = max(versions, key=lambda v: int(v.version))
    model_version = latest_version.version
    print(f"Chargement de {REGISTRY_MODEL_NAME} version {model_version}")

    spark = build_spark_session("score")

    # --- 2. Chargement du modele ---
    # C'est le pipeline complet (pretraitement + modele), pret a l'emploi.
    model = mlflow.spark.load_model(f"models:/{REGISTRY_MODEL_NAME}/{model_version}")

    # --- 3. Reservations a predire ---
    # "~" signifie NON : on garde celles dont l'issue n'est pas encore connue.
    to_score = spark.read.format("delta").load(FEATURES_PATH).filter(~col("is_resolved"))
    total_to_score = to_score.count()
    print(f"Reservations a scorer (futures / non terminees) : {total_to_score}")

    # --- 4. Prediction : ajoute les colonnes "probability" et "prediction" ---
    predictions = model.transform(to_score)

    # --- 5. Mise en forme du resultat ---
    # "probability" contient [P(non annulee), P(annulee)] : l'indice [1] est donc
    # la probabilite d'annulation. "prediction" vaut 1 si elle depasse 0.5.
    # La version du modele et la date du calcul sont gardees pour la tracabilite.
    result = (
        predictions.withColumn("proba_array", vector_to_array(col("probability")))
        .withColumn("probabilite_annulation", col("proba_array")[1])
        .withColumn("prediction_annulation", col("prediction").cast("int"))
        .withColumn("model_version", lit(str(model_version)))
        .withColumn("scored_at", current_timestamp())
        .select(
            "booking_id",
            "probabilite_annulation",
            "prediction_annulation",
            "model_version",
            "scored_at",
        )
    )

    # --- 6. Ecriture dans la couche Gold (exportee ensuite par export_gold.py) ---
    result.write.format("delta").mode("overwrite").save(PREDICTIONS_PATH)
    print(f"predictions ecrites dans {PREDICTIONS_PATH} : {result.count()} lignes")

    # --- 7. Controles affiches dans les logs ---
    print("\nExemple (5 lignes) :")
    result.show(5, truncate=False)

    print("Distribution de la probabilite d'annulation :")
    result.selectExpr(
        "min(probabilite_annulation) as min_proba",
        "avg(probabilite_annulation) as avg_proba",
        "max(probabilite_annulation) as max_proba",
    ).show(truncate=False)

    result.groupBy("prediction_annulation").count().show()

    spark.stop()


if __name__ == "__main__":
    main()
