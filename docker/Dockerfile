# ===========================================================================
# Image unique "voltpredict/stack" :
#   - Airflow 2.9.3 (orchestration)
#   - venv /opt/venv-jobs : pyspark 3.5.3 + Delta 3.2 + Great Expectations 0.18
#     + MLflow 2.14 + connecteurs (Kafka, Postgres JDBC, S3A) pre-resolus
# Utilisee par : airflow, bootstrap, streaming, simulator, jobs, mlflow
# ===========================================================================
# JRE 17 copie depuis l'image Temurin (les miroirs apt Debian sont bloques
# sur ce poste ; la copie evite tout acces apt au build).
FROM eclipse-temurin:17-jre-jammy AS jre

FROM apache/airflow:2.9.3-python3.11

USER root

COPY --from=jre /opt/java/openjdk /opt/java/openjdk

ENV JAVA_HOME=/opt/java/openjdk
ENV PATH="${JAVA_HOME}/bin:${PATH}"
ENV TZ=Europe/Paris
ENV PYTHONUNBUFFERED=1

RUN python3 -m venv /opt/venv-jobs \
    && /opt/venv-jobs/bin/pip install --no-cache-dir --upgrade pip wheel setuptools

COPY requirements-jobs.txt /tmp/requirements-jobs.txt
RUN /opt/venv-jobs/bin/pip install --no-cache-dir -r /tmp/requirements-jobs.txt

# mlflow 2.14 importe pkg_resources, retire de setuptools >= 81 : on fige une
# version compatible dans le venv des jobs (isole du venv Airflow).
# mlflow 2.14 attend egalement le pool SQLAlchemy 2.0 (FallbackAsyncAdaptedQueuePool).
RUN /opt/venv-jobs/bin/pip install --no-cache-dir "setuptools<81" "sqlalchemy==2.0.32"

# Pre-resolution Ivy des jars Spark (Delta, Kafka, JDBC Postgres, S3A/Hadoop-AWS)
# puis copie dans /opt/spark-jars pour un fonctionnement hors-ligne au runtime.
ENV SPARK_EXTRA_JARS_DIR=/opt/spark-jars
RUN /opt/venv-jobs/bin/python - <<'PY'
from pyspark.sql import SparkSession
pkgs = ",".join([
    "io.delta:delta-spark_2.12:3.2.0",
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3",
    "org.postgresql:postgresql:42.7.3",
    "org.apache.hadoop:hadoop-aws:3.3.4",
    "com.amazonaws:aws-java-sdk-bundle:1.12.262",
])
spark = (SparkSession.builder.master("local[1]").appName("warmup")
         .config("spark.jars.packages", pkgs)
         .config("spark.jars.ivy", "/opt/spark-ivy")
         .config("spark.ui.enabled", "false")
         .getOrCreate())
print("JARS RESOLVED:", spark._jsc.sc().listJars().size())
spark.stop()
PY
RUN mkdir -p /opt/spark-jars \
    && find /opt/spark-ivy -name "*.jar" -exec cp {} /opt/spark-jars/ \; \
    && rm -rf /opt/spark-ivy \
    && ls /opt/spark-jars | wc -l

RUN mkdir -p /opt/voltpredict /opt/airflow/logs && chmod -R 777 /opt/airflow

USER airflow
WORKDIR /opt/airflow
