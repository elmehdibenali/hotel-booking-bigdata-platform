"""DAG du pipeline lakehouse : bronze -> silver -> gold -> ML -> export SQL.

Chaque tache delegue l'execution au conteneur "spark" deja demarre par
docker-compose, via `docker exec` (le socket Docker hote est monte dans le
conteneur airflow - voir docker-compose.yml). C'est volontairement simple
(pas de DockerOperator/KubernetesPodOperator) : un seul conteneur Spark
tourne deja en continu pour tout le projet (sleep infinity + spark-submit a
la demande), donc "docker exec" reutilise exactement ce qui fonctionne deja
manuellement et evite de dupliquer la configuration Spark/Delta/Ivy dans un
operateur separe.

Declenchement manuel par defaut (schedule=None) ; passer a "@daily" pour une
execution quotidienne automatique.
"""

from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator

# Bibliotheques telechargees par Spark : Delta Lake, Kafka et le pilote PostgreSQL.
PACKAGES = (
    "io.delta:delta-spark_2.12:3.2.0,"
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,"
    "org.postgresql:postgresql:42.7.4"
)

# Commande commune a toutes les taches ; seul le nom du script change.
SPARK_SUBMIT_TEMPLATE = (
    "docker exec spark bash -c "
    "\"cd /opt/bitnami/spark/apps && spark-submit --packages {packages} {script}\""
)


# Construit la commande complete pour un script donne.
def spark_submit_command(script: str) -> str:
    return SPARK_SUBMIT_TEMPLATE.format(packages=PACKAGES, script=script)


# En cas d'echec, chaque tache est relancee une fois.
default_args = {"retries": 1}

with DAG(
    dag_id="hotel_pipeline",
    description="Bronze batch -> Silver -> Gold -> ML -> export SQL",
    schedule=None,  # declenchement manuel ; mettre "@daily" pour un run quotidien
    start_date=datetime(2026, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=["hotel", "lakehouse"],
) as dag:
    # --- Les 7 taches : une par script Spark ---
    bronze_batch = BashOperator(
        task_id="bronze_batch", bash_command=spark_submit_command("bronze_batch.py")
    )
    silver = BashOperator(task_id="silver", bash_command=spark_submit_command("silver.py"))
    gold_kpi = BashOperator(task_id="gold_kpi", bash_command=spark_submit_command("gold_kpi.py"))
    features = BashOperator(task_id="features", bash_command=spark_submit_command("features.py"))
    train_model = BashOperator(
        task_id="train_model", bash_command=spark_submit_command("train_model.py")
    )
    score = BashOperator(task_id="score", bash_command=spark_submit_command("score.py"))
    export_gold = BashOperator(
        task_id="export_gold", bash_command=spark_submit_command("export_gold.py")
    )

    # --- Ordre d'execution : chaque tache attend le succes de la precedente ---
    bronze_batch >> silver >> gold_kpi >> features >> train_model >> score >> export_gold
