"""
Contract-Aware Semantic Schema Validator & Serial Metadata Extractor
Aligned with ISO/IEC JTC 1/SC 32 metadata principles and IEEE ICoDSE 2025.
"""
from typing import Dict, Any, List, Tuple, Optional
import re


class SerialBatchExtractor:
    """Extracts manufacture year and ISO week from 12-character device serial numbers."""
    SERIAL_PATTERN = re.compile(r"^[A-Z]{3}(\d{2})(0[1-9]|[1-4]\d|5[0-3])[A-Z0-9]{5}$")

    @classmethod
    def extract_year_week(cls, serial_number: str) -> Optional[str]:
        if not serial_number or not isinstance(serial_number, str):
            return None
        m = cls.SERIAL_PATTERN.match(serial_number.strip().upper())
        if not m:
            return None
        year_2d, week_2d = m.group(1), m.group(2)
        return f"20{year_2d}-W{week_2d}"


class TelemetryContractValidator:
    """
    Enforces strict data contracts on incoming streaming telemetry payloads,
    routing schema-drift or out-of-range records to a quarantine dead-letter queue
    without halting downstream analytical pipelines (Fault Containment).
    """
    REQUIRED_FIELDS = {
        "device_id": str,
        "serial_number": str,
        "firmware_version": str,
        "cpu_clock_pct": (int, float),
        "event_timestamp": str,
    }

    def validate_batch(
        self, records: List[Dict[str, Any]]
    ) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
        valid_records: List[Dict[str, Any]] = []
        quarantined_records: List[Dict[str, Any]] = []

        seen_keys = set()
        for rec in records:
            reasons = self._check_record(rec)
            if reasons:
                quarantined_records.append({"record": rec, "quarantine_reasons": reasons})
                continue

            dedup_key = (rec["device_id"], rec["event_timestamp"])
            if dedup_key in seen_keys:
                continue
            seen_keys.add(dedup_key)

            enriched = dict(rec)
            enriched["manufacture_year_week"] = (
                SerialBatchExtractor.extract_year_week(rec["serial_number"]) or "UNKNOWN"
            )
            valid_records.append(enriched)

        return valid_records, quarantined_records

    def _check_record(self, rec: Dict[str, Any]) -> List[str]:
        errors = []
        for field, expected_type in self.REQUIRED_FIELDS.items():
            if field not in rec or rec[field] is None:
                errors.append(f"missing_required_field:{field}")
            elif isinstance(rec[field], bool) or not isinstance(rec[field], expected_type):
                errors.append(f"type_mismatch:{field}")
        if not errors:
            cpu = float(rec["cpu_clock_pct"])
            if cpu < 0.0 or cpu > 100.0:
                errors.append("out_of_bounds:cpu_clock_pct")
        return errors
