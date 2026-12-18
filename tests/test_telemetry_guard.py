import os
import sys
import unittest

ROOT_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(ROOT_DIR, "src"))
sys.path.insert(0, ROOT_DIR)

from telemetry_guard import (
    TelemetryContractValidator,
    SerialBatchExtractor,
    ClockSpeedAnomalyDetector,
    SilentStreamReconciler,
)
from dags.gcp_telemetry_contract_dag import run_telemetry_contract_pipeline


class TestTelemetryGuard(unittest.TestCase):
    def test_serial_batch_extraction(self):
        self.assertEqual(SerialBatchExtractor.extract_year_week("TLS2438A9102"), "2024-W38")
        self.assertIsNone(SerialBatchExtractor.extract_year_week("INVALID-SERIAL"))
        self.assertIsNone(SerialBatchExtractor.extract_year_week(""))

    def test_contract_validation_and_deduplication(self):
        validator = TelemetryContractValidator()
        batch = [
            {
                "device_id": "STB-1001",
                "serial_number": "TLS2512X0001",
                "firmware_version": "v4.2.1",
                "cpu_clock_pct": 58.5,
                "event_timestamp": "2026-10-29T12:00:00Z",
            },
            # Duplicate of STB-1001 at same timestamp (should be deduplicated)
            {
                "device_id": "STB-1001",
                "serial_number": "TLS2512X0001",
                "firmware_version": "v4.2.1",
                "cpu_clock_pct": 58.5,
                "event_timestamp": "2026-10-29T12:00:00Z",
            },
            # Invalid record with out-of-bounds CPU and missing firmware_version
            {
                "device_id": "STB-1002",
                "serial_number": "TLS2512X0002",
                "firmware_version": None,
                "cpu_clock_pct": 140.0,
                "event_timestamp": "2026-10-29T12:00:00Z",
            },
        ]
        valid, quarantined = validator.validate_batch(batch)
        self.assertEqual(len(valid), 1)
        self.assertEqual(valid[0]["manufacture_year_week"], "2025-W12")
        self.assertEqual(len(quarantined), 1)
        self.assertIn("missing_required_field:firmware_version", quarantined[0]["quarantine_reasons"])

    def test_boolean_and_out_of_bounds_cpu_rejected(self):
        validator = TelemetryContractValidator()
        batch = [
            {
                "device_id": "STB-2001",
                "serial_number": "TLS2512X0003",
                "firmware_version": "v4.2.1",
                "cpu_clock_pct": True,  # bool is subclass of int in Python; must be rejected
                "event_timestamp": "2026-12-18T10:00:00Z",
            },
            {
                "device_id": "STB-2002",
                "serial_number": "TLS2512X0004",
                "firmware_version": "v4.2.1",
                "cpu_clock_pct": 105.0,
                "event_timestamp": "2026-12-18T10:00:00Z",
            },
        ]
        valid, quarantined = validator.validate_batch(batch)
        self.assertEqual(len(valid), 0)
        self.assertEqual(len(quarantined), 2)
        self.assertIn("type_mismatch:cpu_clock_pct", quarantined[0]["quarantine_reasons"])
        self.assertIn("out_of_bounds:cpu_clock_pct", quarantined[1]["quarantine_reasons"])

    def test_clock_speed_spike_detection(self):
        detector = ClockSpeedAnomalyDetector(jump_threshold_pct=35.0, saturation_ceiling_pct=95.0)
        events = [
            {"device_id": "STB-1", "cpu_clock_pct": 60.0, "event_timestamp": "t1", "firmware_version": "v4.2"},
            {"device_id": "STB-1", "cpu_clock_pct": 100.0, "event_timestamp": "t2", "firmware_version": "v4.2"},
        ]
        spikes = detector.detect_spikes(events)
        self.assertEqual(len(spikes), 1)
        self.assertEqual(spikes[0]["delta_pct"], 40.0)

    def test_silent_stream_reconciler(self):
        streaming = {"STB-1", "STB-2", "STB-3"}
        reporting = {"STB-1", "STB-3"}
        silent = SilentStreamReconciler.find_silent_streaming_devices(streaming, reporting)
        self.assertEqual(silent, ["STB-2"])

    def test_end_to_end_airflow_pipeline_callable(self):
        raw_records = [
            {
                "device_id": "STB-10",
                "serial_number": "TLS2505A1234",
                "firmware_version": "v5.0.1",
                "cpu_clock_pct": 55.0,
                "event_timestamp": "2026-12-18T09:00:00Z",
            },
            {
                "device_id": "STB-10",
                "serial_number": "TLS2505A1234",
                "firmware_version": "v5.0.1",
                "cpu_clock_pct": 98.0,
                "event_timestamp": "2026-12-18T09:05:00Z",
            },
            {
                "device_id": "STB-BAD",
                "serial_number": "TLS2505A9999",
                "firmware_version": None,
                "cpu_clock_pct": 40.0,
                "event_timestamp": "2026-12-18T09:00:00Z",
            },
        ]
        result = run_telemetry_contract_pipeline(
            raw_records=raw_records,
            active_streaming_device_ids={"STB-10", "STB-SILENT"},
        )
        self.assertEqual(result["valid_count"], 2)
        self.assertEqual(result["quarantined_count"], 1)
        self.assertEqual(result["anomaly_count"], 1)
        self.assertEqual(result["silent_devices"], ["STB-SILENT"])


if __name__ == "__main__":
    unittest.main()
