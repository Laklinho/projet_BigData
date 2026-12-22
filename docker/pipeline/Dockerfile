# Image unique pour le simulateur, Spark, MLflow et Airflow.
# Airflow garde son propre environnement Python ; Spark, MLflow et
# Great Expectations sont isolés dans /opt/venv pour éviter les conflits.
FROM eclipse-temurin:17-jre-jammy AS java

FROM apache/airflow:2.11.2-python3.11
USER root
COPY --from=java /opt/java/openjdk /opt/java/openjdk
RUN mkdir -p /opt/venv /opt/jars /lake /mlflow && chown -R airflow:0 /opt/venv /opt/jars /lake /mlflow
ENV JAVA_HOME=/opt/java/openjdk

USER airflow
COPY requirements.txt constraints.txt /tmp/
RUN python -m venv /opt/venv \
 && /opt/venv/bin/pip install --no-cache-dir -r /tmp/requirements.txt -c /tmp/constraints.txt

# Connecteurs Spark téléchargés à la construction : aucun accès Internet à l'exécution.
RUN cd /opt/jars && for chemin in \
      io/delta/delta-spark_2.12/3.3.2/delta-spark_2.12-3.3.2.jar \
      io/delta/delta-storage/3.3.2/delta-storage-3.3.2.jar \
      org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.7/spark-sql-kafka-0-10_2.12-3.5.7.jar \
      org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.7/spark-token-provider-kafka-0-10_2.12-3.5.7.jar \
      org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
      org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar \
      org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar ; do \
      curl -fsSLO --retry 2 "https://repo1.maven.org/maven2/$chemin" \
      || curl -fsSLO --retry 5 "https://maven-central.storage-download.googleapis.com/maven2/$chemin" \
      || exit 1 ; done
ENV PYTHONPATH=/opt/projet/jobs
WORKDIR /opt/projet
