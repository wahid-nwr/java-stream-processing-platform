from datetime import timedelta
import logging
import socket

import pendulum
from airflow.sdk import dag, task


@dag(
    dag_id="transaction_reconciliation_readiness",
    description="Check infrastructure dependencies for transaction reconciliation",
    schedule="0 2 * * *",
    start_date=pendulum.datetime(2026, 12, 26, tz="Asia/Dhaka"),
    catchup=False,
    default_args={
        "owner": "transaction-platform",
        "retries": 2,
        "retry_delay": timedelta(seconds=15),
    },
    tags=["transactions", "reconciliation", "infrastructure"],
)
def transaction_reconciliation_readiness():

    @task
    def check_kafka():
        host = "kafka"
        port = 29092

        try:
            with socket.create_connection((host, port), timeout=5):
                logging.info("Kafka is reachable at %s:%s", host, port)
                return "Kafka: AVAILABLE"
        except OSError as exc:
            raise RuntimeError(f"Kafka is unavailable: {exc}") from exc

    @task
    def check_postgres():
        host = "postgres"
        port = 5432

        try:
            with socket.create_connection((host, port), timeout=5):
                logging.info("PostgreSQL is reachable at %s:%s", host, port)
                return "PostgreSQL: AVAILABLE"
        except OSError as exc:
            raise RuntimeError(f"PostgreSQL is unavailable: {exc}") from exc

    @task
    def readiness_summary(kafka_status, postgres_status):
        logging.info("Infrastructure readiness check completed")
        logging.info(kafka_status)
        logging.info(postgres_status)

        return {
            "kafka": kafka_status,
            "postgres": postgres_status,
            "status": "READY",
        }

    kafka = check_kafka()
    postgres = check_postgres()

    readiness_summary(kafka, postgres)


transaction_reconciliation_readiness()