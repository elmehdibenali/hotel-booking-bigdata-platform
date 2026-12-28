# Image du conteneur "spark" : Spark 3.5.3 + bibliotheques Python du projet.
# Les scripts ne sont pas copies dans l'image, ils sont montes par docker-compose.yml.

FROM bitnamilegacy/spark:3.5.3

# Droits root necessaires pour installer des paquets.
USER root
# 1. Outils de compilation
# 2. Bibliotheques Python : qualite (Great Expectations), pandas, MLflow
# 3. Declaration de l'utilisateur 1001 (sans elle, Ivy et Hadoop echouent)
# 4. Dossier de cache des packages Spark, accessible a cet utilisateur
RUN install_packages build-essential \
    && pip install --no-cache-dir great_expectations==0.18.19 pandas==2.2.2 pyarrow==14.0.2 mlflow==2.17.2 \
    && echo "sparkuser:x:1001:0:Spark User:/opt/bitnami/spark:/bin/bash" >> /etc/passwd \
    && mkdir -p /opt/bitnami/spark/.ivy2 && chown -R 1001:0 /opt/bitnami/spark/.ivy2

# Rend spark-submit et python3 accessibles avec "docker exec".
ENV HOME=/opt/bitnami/spark
ENV PATH="/opt/bitnami/spark/bin:/opt/bitnami/spark/venv/bin:/opt/bitnami/python/bin:${PATH}"
# Retour a un utilisateur sans privileges pour executer les jobs.
USER 1001
