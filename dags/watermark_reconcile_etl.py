from __future__ import annotations

import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from airflow import DAG
from airflow.operators.python import PythonOperator

try:
    from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import SparkKubernetesOperator
except Exception:  # pragma: no cover
    SparkKubernetesOperator = None  # type: ignore[assignment]

REPO_ROOT = Path(__file__).resolve().parents[1]
SRC_ROOT = REPO_ROOT / "src"
if str(SRC_ROOT) not in sys.path:
    sys.path.insert(0, str(SRC_ROOT))

from etl.pipeline import (  # noqa: E402
    stage_audit,
    stage_gate,
    stage_generate,
    stage_ingest,
    stage_publish,
    stage_reconcile,
    stage_snapshot,
    today_utc,
)
from etl.settings import load_settings  # noqa: E402


def _run_id(context: dict[str, Any]) -> str:
    dag_run = context.get("dag_run")
    if dag_run is None:
        return datetime.now(timezone.utc).strftime("manual-%Y%m%dT%H%M%SZ")
    return dag_run.run_id.replace(":", "_")


def _ds(context: dict[str, Any]) -> str:
    return str(context.get("ds") or today_utc())


def _inject_late_burst(context: dict[str, Any]) -> bool:
    dag_run = context.get("dag_run")
    if dag_run and dag_run.conf:
        return bool(dag_run.conf.get("inject_late_burst", False))
    return False


def _watermark_minutes(context: dict[str, Any]) -> int:
    dag_run = context.get("dag_run")
    if dag_run and dag_run.conf:
        return int(dag_run.conf.get("watermark_minutes", 5))
    return 5


def t01_generate_packets(**context: dict[str, Any]) -> None:
    stage_generate(
        run_id=_run_id(context),
        count=480,
        seed=17,
        inject_late_burst=_inject_late_burst(context),
        settings=load_settings(),
        ds=_ds(context),
    )


def t02_ingest_bronze(**context: dict[str, Any]) -> None:
    stage_ingest(run_id=_run_id(context), settings=load_settings(), ds=_ds(context))


def t03_build_snapshot(**context: dict[str, Any]) -> None:
    stage_snapshot(
        run_id=_run_id(context),
        settings=load_settings(),
        ds=_ds(context),
        watermark_minutes=_watermark_minutes(context),
    )


def t04_reconcile_late(**context: dict[str, Any]) -> None:
    stage_reconcile(run_id=_run_id(context), settings=load_settings(), ds=_ds(context))


def t05_gate_reconciliation(**context: dict[str, Any]) -> None:
    stage_gate(run_id=_run_id(context), settings=load_settings(), ds=_ds(context))


def t06_publish_gold(**context: dict[str, Any]) -> None:
    stage_publish(run_id=_run_id(context), settings=load_settings(), ds=_ds(context))


def t07_emit_audit_bundle(**context: dict[str, Any]) -> None:
    stage_audit(run_id=_run_id(context), settings=load_settings(), ds=_ds(context))


default_args = {
    "owner": "data-platform",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=3),
}

use_spark_k8s = str(os.getenv("USE_SPARK_K8S", "false")).lower() in {"1", "true", "yes"}

with DAG(
    dag_id="watermark_reconcile_etl",
    description="Watermark + late-event reconciliation ETL",
    schedule_interval=None,
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    default_args=default_args,
    tags=["kubernetes", "etl", "watermark", "reconciliation"],
) as dag:
    generate = PythonOperator(task_id="t01_generate_packets", python_callable=t01_generate_packets)
    ingest = PythonOperator(task_id="t02_ingest_bronze", python_callable=t02_ingest_bronze)

    if SparkKubernetesOperator is not None and use_spark_k8s:
        snapshot = SparkKubernetesOperator(
            task_id="t03_build_snapshot",
            namespace=os.getenv("SPARK_NAMESPACE", "spark"),
            application_file="/opt/airflow/dags/repo/k8s/spark/snapshot_transform.yaml",
            do_xcom_push=False,
        )
        reconcile = SparkKubernetesOperator(
            task_id="t04_reconcile_late",
            namespace=os.getenv("SPARK_NAMESPACE", "spark"),
            application_file="/opt/airflow/dags/repo/k8s/spark/reconcile_transform.yaml",
            do_xcom_push=False,
        )
    else:
        snapshot = PythonOperator(task_id="t03_build_snapshot", python_callable=t03_build_snapshot)
        reconcile = PythonOperator(task_id="t04_reconcile_late", python_callable=t04_reconcile_late)

    gate = PythonOperator(
        task_id="t05_gate_reconciliation", python_callable=t05_gate_reconciliation
    )
    publish = PythonOperator(task_id="t06_publish_gold", python_callable=t06_publish_gold)
    audit = PythonOperator(task_id="t07_emit_audit_bundle", python_callable=t07_emit_audit_bundle)

    generate >> ingest >> snapshot >> reconcile >> gate >> publish >> audit
