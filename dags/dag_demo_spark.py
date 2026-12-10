"""
DAG_DEMO_SPARK : lance le job jobs_spark/demo_job.py dans un pod Spark sur Kubernetes.

Fonctionnement (README, étape 6) :
  - ce fichier est synchronisé depuis Gitea vers Airflow par git-sync (dossier dags/) ;
  - le script Spark, lui, est DANS l'image Docker (Dockerfile -> /opt/spark/app/demo_job.py).
    Script modifié = reconstruire l'image, la pousser, puis changer IMAGE ci-dessous.

Prérequis : Spark Operator installé dans le cluster, connexion Airflow "kubernetes_default".
Déclenchement manuel uniquement (bouton "Trigger DAG").
"""
from datetime import datetime, timedelta

try:                                    # Airflow 3
    from airflow.sdk import DAG
    from airflow.providers.standard.operators.empty import EmptyOperator
except ImportError:                     # Airflow 2
    from airflow import DAG
    from airflow.operators.empty import EmptyOperator
from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import SparkKubernetesOperator

# ------------------------------------------------------------------
# A ADAPTER à ton cluster
# ------------------------------------------------------------------
NAMESPACE = "spark-jobs"                                # namespace où tournent les pods Spark
IMAGE = "<registre>/<utilisateur>/spark-jobs:0.1"       # image construite avec le Dockerfile
SERVICE_ACCOUNT = "spark"                               # compte de service du Spark Operator
SPARK_VERSION = "4.0.1"

APPLICATION_SPARK = f"""
apiVersion: sparkoperator.k8s.io/v1beta2
kind: SparkApplication
metadata:
  name: demo-gitea-lab-{{{{ ts_nodash | lower }}}}-{{{{ task_instance.try_number }}}}
  namespace: {NAMESPACE}
spec:
  type: Python
  pythonVersion: "3"
  mode: cluster
  image: {IMAGE}
  imagePullPolicy: Always
  mainApplicationFile: local:///opt/spark/app/demo_job.py
  sparkVersion: "{SPARK_VERSION}"
  driver:
    cores: 1
    memory: 1g
    serviceAccount: {SERVICE_ACCOUNT}
  executor:
    instances: 1
    cores: 1
    memory: 1g
"""

with DAG(
    dag_id="DAG_DEMO_SPARK",
    description="Demo Gitea-lab : job PySpark lancé par le Spark Operator",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "Gitea-lab",
        "retries": 0,
        "retry_delay": timedelta(minutes=5),
    },
    tags=["demo", "spark", "gitea-lab"],
) as dag:

    debut = EmptyOperator(task_id="debut")

    demo_spark = SparkKubernetesOperator(
        task_id="demo_spark",
        namespace=NAMESPACE,
        application_file=APPLICATION_SPARK,
        kubernetes_conn_id="kubernetes_default",
        do_xcom_push=False,
        execution_timeout=timedelta(minutes=30),
    )

    fin = EmptyOperator(task_id="fin")

    debut >> demo_spark >> fin
