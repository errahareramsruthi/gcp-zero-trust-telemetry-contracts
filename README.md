# `gcp-zero-trust-telemetry-contracts`

**Zero-Trust Cloud-Native Telemetry Ingestion, Semantic Schema-Contract Reconciliation & Fault-Contained Anomaly Detection for High-Velocity IoT/STB Streams (Terraform + PySpark + BigQuery + Airflow)**

[![License: Apache 2.0](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)
[![Python 3.9+](https://img.shields.io/badge/Python-3.9%2B-3776AB.svg)](pyproject.toml)
[![IEEE Xplore Cited Architecture](https://img.shields.io/badge/IEEE_Xplore-ICoDSE_%7C_ICICoS_%7C_ICICNCT_%7C_ICACRS-00629B.svg)](#scholarly-citations--standards-alignment)

**Author & Maintainer:** **Sruthi Erra Hareram** (ORCID: `0009-0005-7289-4079` | IEEE Senior Member `#101491947` | Canadian Mirror Committee Member & Expert, `ISO/IEC JTC 1/SC 32` *Data Management & Interchange* & `ISO/IEC JTC 1/SC 41` *IoT and Digital Twin* | Member, `DGSI TC #1`)

---

## Overview

Modern telecommunications (set-top box fleets of `100,000+` devices) and industrial IoT (OT/IIoT) telemetry platforms face three critical failure modes at `10+ TB/day` scale:
1. **Silent Telemetry Dropouts:** Devices actively streaming media or operating in the field stop emitting heartbeat telemetry without triggering infrastructure alerts.
2. **Schema Drift & Poison-Pill Payloads:** Firmware rollouts introduce unannounced nested JSON mutations that break downstream BigQuery / Delta Lake analytical tables.
3. **Security & Compliance Drift:** Ad-hoc provisioning of Pub/Sub, GCS, Cloud Functions, and BigQuery without CMEK encryption, VPC Service Controls, and least-privilege IAM.

`gcp-zero-trust-telemetry-contracts` provides a **reusable two-layer reference framework**:
- **`terraform/`** — A hardened **Terraform GCP Zero-Trust Telemetry Blueprint** (extending the architecture presented at **HashiCorp HashiTalks: Securely Building 2025**) provisioning CMEK-encrypted Pub/Sub ingestion, dead-letter quarantine buckets, time-partitioned & clustered BigQuery tables, and least-privilege service accounts.
- **`src/telemetry_guard/`** — A zero-dependency Python / PySpark **Semantic Schema-Contract Validator, Silent-Session Reconciler, and Hardware Clock-Speed Anomaly Detector**, complete with an Apache Airflow (Cloud Composer) reference DAG (`dags/gcp_telemetry_contract_dag.py`).

---

## Repository Structure

```text
gcp-zero-trust-telemetry-contracts/
├── .github/workflows/ci.yml            # Multi-version Python CI test workflow
├── dags/
│   └── gcp_telemetry_contract_dag.py   # Cloud Composer / Apache Airflow reference DAG
├── src/telemetry_guard/
│   ├── __init__.py
│   ├── anomaly_detector.py             # Clock-speed saturation detector & silent-stream reconciler
│   └── contract_validator.py           # Semantic contract validator & serial batch extractor
├── terraform/
│   ├── main.tf                         # Zero-trust GCP Pub/Sub + GCS + BigQuery + CMEK blueprint
│   ├── variables.tf
│   └── outputs.tf
├── tests/
│   └── test_telemetry_guard.py         # Unit & end-to-end pipeline test suite
├── CITATION.cff
├── LICENSE
└── pyproject.toml
```

---

## Quick Start

```bash
# Run the full unit & end-to-end DAG pipeline test suite
python3 -m unittest discover -s tests -v
```

---

## Scholarly Citations & Standards Alignment

If you adopt this module or data-contract validator in research or production, please cite Ms. Erra Hareram's peer-reviewed **IEEE** publications:

1. **S. Erra Hareram**, *"Designing Resilient Cloud Based ETL Systems for Scalable Business Intelligence,"* in **Proc. 2025 IEEE Int. Conf. Data and Software Engineering (ICoDSE)**, IEEE Xplore, 2025.
2. **S. Erra Hareram**, *"Enhancing Data Usability Through Cloud Native Visualization and Predictive Frameworks,"* in **Proc. 2025 IEEE 8th Int. Conf. Informatics and Computational Sciences (ICICoS)**, IEEE Xplore, 2025.
3. **S. Erra Hareram**, *"Resilient Cloud Native Architecture for Predictive Anomaly Detection in Industrial IoT with a Case Study on Securing Operational Technology Pipelines,"* in **Proc. 2025 Int. Conf. Intelligent Communication Networks and Computational Techniques (ICICNCT)**, 2025.
4. **S. Erra Hareram**, *"Probabilistic Ancestry Recovery in Distributed Data Transformation Graphs,"* in **Proc. 2026 5th IEEE Int. Conf. Automation, Computing and Renewable Systems (ICACRS)**, 2026.

Aligned with emerging international data-governance and IoT standards developed within **`ISO/IEC JTC 1/SC 32`** (`ISO/IEC 11179-37`, `ISO/IEC DIS 24927`, `ISO/IEC AWI 26029`) and **`ISO/IEC JTC 1/SC 41`** (`ISO/IEC 30141`, `ISO/IEC 30175`).
