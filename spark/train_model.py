"""Entrainement du modele de prediction d'annulation (Spark MLlib + MLflow).

Deux modeles sont entraines sur lakehouse/gold/features_ml (lignes
is_resolved=True uniquement) :
  - une regression logistique (baseline) ;
  - un RandomForestClassifier.

Le decoupage train/test se fait par date de reservation (booking_date) :
les 20% de reservations les plus recentes forment le jeu de test, pour
simuler une evaluation "dans le futur" plutot qu'un split aleatoire qui
melangerait les periodes.

Chaque run est logge dans MLflow (parametres, metriques, modele Spark). Le
meilleur des deux modeles (AUC ROC le plus eleve) est enregistre dans le
Model Registry sous le nom "cancellation_model".

Usage (dans le conteneur spark) :
    spark-submit --packages io.delta:delta-spark_2.12:3.2.0 train_model.py
"""

import os

import mlflow
import mlflow.spark
from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator, MulticlassClassificationEvaluator
from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.sql.functions import col

from spark_session import LAKEHOUSE_ROOT, build_spark_session

# Table d'entree, et noms utilises dans MLflow (experience et registre).
FEATURES_PATH = f"{LAKEHOUSE_ROOT}/gold/features_ml"
EXPERIMENT_NAME = "cancellation_model"
REGISTRY_MODEL_NAME = "cancellation_model"

# Variables numeriques : utilisees telles quelles par le modele.
NUMERIC_FEATURES = [
    "lead_time_days",
    "nights",
    "price_per_night",
    "price_total",
    "nb_guests",
    "booking_month",
    "booking_dow",
    "checkin_month",
]
# Variables textuelles : a convertir en nombres avant l'entrainement.
CATEGORICAL_FEATURES = ["channel", "room_type"]
# Cible a predire : 1 = reservation annulee, 0 = non annulee.
LABEL_COL = "is_cancelled"


# Pretraitement commun aux deux modeles : transforme chaque reservation en un
# vecteur de nombres.
def build_preprocessing_stages():
    stages = []
    ohe_outputs = []
    for c in CATEGORICAL_FEATURES:
        # StringIndexer : texte -> numero (ex. "booking" -> 0).
        # handleInvalid="keep" : une valeur jamais vue a l'entrainement est
        # rangee dans une categorie a part au lieu de provoquer une erreur.
        indexer = StringIndexer(inputCol=c, outputCol=f"{c}_idx", handleInvalid="keep")
        # OneHotEncoder : numero -> vecteur de 0/1, pour que le modele ne
        # suppose pas un ordre entre les categories.
        encoder = OneHotEncoder(inputCol=f"{c}_idx", outputCol=f"{c}_ohe")
        stages += [indexer, encoder]
        ohe_outputs.append(f"{c}_ohe")

    # VectorAssembler : regroupe toutes les variables dans une seule colonne
    # "features". handleInvalid="skip" ignore les lignes avec valeur manquante.
    assembler = VectorAssembler(
        inputCols=NUMERIC_FEATURES + ohe_outputs,
        outputCol="features",
        handleInvalid="skip",
    )
    stages.append(assembler)
    return stages


# Mesure la qualite des predictions sur le jeu de test.
def evaluate(predictions):
    # AUC ROC : capacite a classer une annulation au-dessus d'une non-annulation
    # (0.5 = hasard, 1 = parfait). C'est le critere de choix du modele.
    auc_roc = BinaryClassificationEvaluator(
        labelCol=LABEL_COL, rawPredictionCol="rawPrediction", metricName="areaUnderROC"
    ).evaluate(predictions)
    # AUC PR : compromis precision/rappel sur la classe "annulee" (minoritaire).
    auc_pr = BinaryClassificationEvaluator(
        labelCol=LABEL_COL, rawPredictionCol="rawPrediction", metricName="areaUnderPR"
    ).evaluate(predictions)
    # F1, precision et rappel sont ponderes par la taille des deux classes : ce ne
    # sont pas les scores de la seule classe "annulee".
    f1 = MulticlassClassificationEvaluator(
        labelCol=LABEL_COL, predictionCol="prediction", metricName="f1"
    ).evaluate(predictions)
    precision = MulticlassClassificationEvaluator(
        labelCol=LABEL_COL, predictionCol="prediction", metricName="weightedPrecision"
    ).evaluate(predictions)
    recall = MulticlassClassificationEvaluator(
        labelCol=LABEL_COL, predictionCol="prediction", metricName="weightedRecall"
    ).evaluate(predictions)
    return {
        "auc_roc": auc_roc,
        "auc_pr": auc_pr,
        "f1": f1,
        "precision": precision,
        "recall": recall,
    }


def main() -> None:
    # --- 1. Connexion a MLflow, qui garde la trace de chaque entrainement ---
    tracking_uri = os.environ.get("MLFLOW_TRACKING_URI", "http://mlflow:5000")
    mlflow.set_tracking_uri(tracking_uri)
    mlflow.set_experiment(EXPERIMENT_NAME)

    spark = build_spark_session("train-model")

    # --- 2. Chargement des donnees ---
    # Seules les reservations dont l'issue est connue servent a l'entrainement.
    df = spark.read.format("delta").load(FEATURES_PATH).filter(col("is_resolved"))
    df = df.withColumn(LABEL_COL, col(LABEL_COL).cast("double"))

    # --- 3. Decoupage train/test ---
    # Split train/test par date : les reservations les plus recentes (20%)
    # vont dans le test set.
    # La date est convertie en nombre, puis le seuil est le quantile 0.8 :
    # avant le seuil = entrainement (~80%), a partir du seuil = test (~20%).
    booking_ts = df.withColumn("booking_ts", col("booking_date").cast("timestamp").cast("long"))
    threshold = booking_ts.approxQuantile("booking_ts", [0.8], 0.0)[0]
    train_df = booking_ts.filter(col("booking_ts") < threshold).drop("booking_ts")
    test_df = booking_ts.filter(col("booking_ts") >= threshold).drop("booking_ts")

    # Garde les deux jeux en memoire : ils sont relus plusieurs fois.
    train_df.cache()
    test_df.cache()
    print(f"Train : {train_df.count()} lignes, Test : {test_df.count()} lignes")
    print(
        f"Taux d'annulation train={train_df.filter(col(LABEL_COL) == 1).count() / train_df.count():.3f} "
        f"test={test_df.filter(col(LABEL_COL) == 1).count() / test_df.count():.3f}"
    )

    # --- 4. Definition des deux modeles a comparer ---
    # Regression logistique : modele simple de reference (regParam = regularisation,
    # limite le surapprentissage).
    # Random forest : 100 arbres de profondeur 8 (seed fixe = resultat reproductible).
    preprocessing = build_preprocessing_stages()

    models = {
        "logistic_regression": LogisticRegression(
            featuresCol="features", labelCol=LABEL_COL, maxIter=50, regParam=0.01
        ),
        "random_forest": RandomForestClassifier(
            featuresCol="features", labelCol=LABEL_COL, numTrees=100, maxDepth=8, seed=42
        ),
    }

    # --- 5. Entrainement, evaluation et suivi de chaque modele ---
    results = {}
    for name, classifier in models.items():
        # Le pipeline enchaine pretraitement + modele : les memes transformations
        # seront donc appliquees automatiquement au moment de la prediction.
        pipeline = Pipeline(stages=preprocessing + [classifier])
        with mlflow.start_run(run_name=name) as run:
            # Apprentissage sur le train, puis prediction sur le test (jamais vu).
            model = pipeline.fit(train_df)
            predictions = model.transform(test_df)
            metrics = evaluate(predictions)

            # Parametres, metriques et modele sont enregistres dans MLflow.
            params = {"model_type": name}
            if name == "logistic_regression":
                params.update({"maxIter": classifier.getMaxIter(), "regParam": classifier.getRegParam()})
            else:
                params.update({"numTrees": classifier.getNumTrees(), "maxDepth": classifier.getMaxDepth()})

            mlflow.log_params(params)
            mlflow.log_metrics(metrics)
            mlflow.spark.log_model(model, artifact_path="model")

            results[name] = {"run_id": run.info.run_id, **metrics}
            print(f"\n[{name}] run_id={run.info.run_id}")
            for k, v in metrics.items():
                print(f"  {k}: {v:.4f}")

    # --- 6. Tableau comparatif des deux modeles ---
    print("\n" + "=" * 70)
    print("Tableau comparatif")
    print("=" * 70)
    header = f"{'model':<22}{'auc_roc':>10}{'auc_pr':>10}{'f1':>10}{'precision':>12}{'recall':>10}"
    print(header)
    for name, m in results.items():
        print(
            f"{name:<22}{m['auc_roc']:>10.4f}{m['auc_pr']:>10.4f}{m['f1']:>10.4f}"
            f"{m['precision']:>12.4f}{m['recall']:>10.4f}"
        )

    # --- 7. Selection du meilleur modele (AUC ROC la plus elevee) ---
    best_name = max(results, key=lambda n: results[n]["auc_roc"])
    best_run_id = results[best_name]["run_id"]
    print(f"\nMeilleur modele : {best_name} (run_id={best_run_id}, auc_roc={results[best_name]['auc_roc']:.4f})")

    # Ajout au Model Registry : cree une nouvelle version de "cancellation_model",
    # que score.py chargera ensuite.
    model_uri = f"runs:/{best_run_id}/model"
    registered = mlflow.register_model(model_uri, REGISTRY_MODEL_NAME)
    print(f"Modele enregistre dans le registry : {REGISTRY_MODEL_NAME} version {registered.version}")

    spark.stop()


if __name__ == "__main__":
    main()
