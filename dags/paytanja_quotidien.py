"""DAG quotidien Bronze -> Silver -> controle qualite (bloquant) -> Gold.
Idempotent : chaque etape remplace les donnees du jour ({{ ds }}), on peut donc la relancer.
Adaptez SPARK_SUBMIT a la facon dont Airflow lance Spark dans la stack du chapitre 8."""
import os
from datetime import datetime
from airflow import DAG
from airflow.operators.bash import BashOperator

SPARK_SUBMIT = os.getenv(
    "SPARK_SUBMIT",
    "docker exec -e PYTHONPATH=/app:/app/streaming spark /opt/spark/bin/spark-submit --master local[2] "
    "--driver-memory 1500m --py-files /app/commun.py "
    "--packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0")

with DAG("paytanja_quotidien", start_date=datetime(2026, 12, 1), schedule="@daily",
         catchup=False, default_args={"retries": 1}) as dag:
    silver = BashOperator(task_id="silver", bash_command=f"{SPARK_SUBMIT} /app/batch/silver.py {{{{ ds }}}}")
    controle = BashOperator(task_id="controle_qualite",
                            bash_command=f"{SPARK_SUBMIT} /app/batch/controle.py {{{{ ds }}}}")
    gold = BashOperator(task_id="gold", bash_command=f"{SPARK_SUBMIT} /app/batch/gold.py {{{{ ds }}}}")
    silver >> controle >> gold      # si controle echoue, gold ne s'execute pas
