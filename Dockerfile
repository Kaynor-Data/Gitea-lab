# Image Spark contenant les jobs PySpark du dépôt (dossier jobs_spark/).
# Le DAG Airflow lance un pod Spark avec cette image : le script exécuté est
# celui copié ici (mainApplicationFile: local:///opt/spark/app/<script>.py).
#
# Build : docker build -t spark-jobs:0.1 .
# Test  : docker run --rm spark-jobs:0.1 /opt/spark/bin/spark-submit /opt/spark/app/demo_job.py

ARG SPARK_IMAGE=spark:4.0.1-scala2.13-java17-python3-ubuntu
FROM ${SPARK_IMAGE}

ARG POSTGRES_JDBC_VERSION=42.7.2
ARG ORACLE_JDBC_VERSION=23.2.0.0

USER root

# Pilotes JDBC (PostgreSQL / Citus et Oracle) dans le classpath de Spark
ADD https://repo1.maven.org/maven2/org/postgresql/postgresql/${POSTGRES_JDBC_VERSION}/postgresql-${POSTGRES_JDBC_VERSION}.jar /opt/spark/jars/
ADD https://repo1.maven.org/maven2/com/oracle/database/jdbc/ojdbc11/${ORACLE_JDBC_VERSION}/ojdbc11-${ORACLE_JDBC_VERSION}.jar /opt/spark/jars/
RUN chmod 644 /opt/spark/jars/postgresql-*.jar /opt/spark/jars/ojdbc11-*.jar

# Librairies Python utilisées par les jobs
RUN PIP_BREAK_SYSTEM_PACKAGES=1 pip3 install --no-cache-dir psycopg2-binary==2.9.10

# Scripts des jobs Spark
COPY jobs_spark/ /opt/spark/app/

# Utilisateur non-root de l'image officielle (uid 185)
USER 185
