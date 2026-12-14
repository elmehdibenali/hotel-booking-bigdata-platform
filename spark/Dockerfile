FROM bitnamilegacy/spark:3.5.3

USER root
RUN install_packages build-essential \
    && pip install --no-cache-dir great_expectations==0.18.19 pandas==2.2.2 pyarrow==14.0.2 mlflow==2.17.2 \
    && echo "sparkuser:x:1001:0:Spark User:/opt/bitnami/spark:/bin/bash" >> /etc/passwd \
    && mkdir -p /opt/bitnami/spark/.ivy2 && chown -R 1001:0 /opt/bitnami/spark/.ivy2

ENV HOME=/opt/bitnami/spark
ENV PATH="/opt/bitnami/spark/bin:/opt/bitnami/spark/venv/bin:/opt/bitnami/python/bin:${PATH}"
USER 1001
