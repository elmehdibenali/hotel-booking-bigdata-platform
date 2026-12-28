# Image du conteneur "airflow" : Airflow 2.10.3 + client Docker.

FROM apache/airflow:2.10.3-python3.12

# Droits root necessaires pour installer des paquets.
USER root
# Client Docker : le DAG lance les jobs avec "docker exec spark ...".
# Le cache apt est supprime pour alleger l'image.
RUN apt-get update \
    && apt-get install -y --no-install-recommends docker.io \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# Retour a l'utilisateur standard de l'image (docker-compose.yml impose ensuite
# root, pour acceder au socket Docker).
USER airflow
