"""
Apache Airflow / Google Cloud Composer Reference DAG
Zero-Trust Cloud-Native Telemetry Contract Enforcement, Spike Detection & Silent-Stream Reconciliation.

Author: Sruthi Erra Hareram (IEEE Senior Member #101491947 | ISO/IEC JTC 1/SC 32 & SC 41 Canadian Expert)
License: Apache-2.0
"""
from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any, Dict, List, Set

from telemetry_guard import (
    ClockSpeedAnomalyDetector,
    SilentStreamReconciler,
    TelemetryContractValidator,
)


def run_telemetry_contract_pipeline(
    raw_records: List[Dict[str, Any]],
    active_streaming_device_ids: Set[str],
    jump_threshold_pct: float = 35.0,
    saturation_ceiling_pct: float = 95.0,
) -> Dict[str, Any]:
    """
    Executes the deterministic three-stage telemetry quality & fault-containment pipeline:
      1. Semantic schema-contract validation, deduplication, and quarantine routing (DLQ).
      2. Consecutive-window CPU clock saturation spike detection.
      3. Cross-stream reconciliation to detect silent devices actively streaming without telemetry.

    Designed for direct invocation inside Cloud Composer / Apache Airflow PythonOperator tasks
    or standalone PySpark/batch runners.
    """
    validator = TelemetryContractValidator()
    valid_records, quarantined_records = validator.validate_batch(raw_records)

    detector = ClockSpeedAnomalyDetector(
        jump_threshold_pct=jump_threshold_pct,
        saturation_ceiling_pct=saturation_ceiling_pct,
    )
    ordered_valid = sorted(
        valid_records, key=lambda r: (r["device_id"], r["event_timestamp"])
    )
    cpu_anomalies = detector.detect_spikes(ordered_valid)

    reporting_device_ids = {rec["device_id"] for rec in valid_records}
    silent_devices = SilentStreamReconciler.find_silent_streaming_devices(
        active_streaming_device_ids=active_streaming_device_ids,
        reporting_telemetry_device_ids=reporting_device_ids,
    )

    return {
        "valid_count": len(valid_records),
        "quarantined_count": len(quarantined_records),
        "anomaly_count": len(cpu_anomalies),
        "silent_device_count": len(silent_devices),
        "valid_records": valid_records,
        "quarantined_records": quarantined_records,
        "cpu_anomalies": cpu_anomalies,
        "silent_devices": silent_devices,
    }


def _airflow_task_execute(**context: Any) -> Dict[str, Any]:
    """Default Cloud Composer task entrypoint pulling micro-batch payloads from DAG run conf."""
    dag_run = context.get("dag_run")
    conf = (dag_run.conf or {}) if dag_run else {}
    raw_records = conf.get("raw_records", [])
    active_streaming_ids = set(conf.get("active_streaming_device_ids", []))
    return run_telemetry_contract_pipeline(
        raw_records=raw_records,
        active_streaming_device_ids=active_streaming_ids,
    )


try:
    from airflow import DAG
    from airflow.operators.python import PythonOperator

    DEFAULT_ARGS = {
        "owner": "sruthi-erra-hareram",
        "depends_on_past": False,
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
    }

    with DAG(
        dag_id="gcp_zero_trust_telemetry_contracts",
        description=(
            "Enforces schema contracts, routes poison-pill telemetry to quarantine, "
            "detects CPU saturation spikes, and reconciles silent streaming devices."
        ),
        default_args=DEFAULT_ARGS,
        start_date=datetime(2026, 1, 1),
        schedule="*/15 * * * *",
        catchup=False,
        tags=["gcp", "zero-trust", "telemetry", "data-contracts", "iso-sc32"],
    ) as dag:
        enforce_contracts_and_reconcile = PythonOperator(
            task_id="enforce_telemetry_contracts_and_reconcile",
            python_callable=_airflow_task_execute,
        )
except ImportError:
    # Allows standalone unit testing and PySpark execution without an Airflow installation.
    dag = None
