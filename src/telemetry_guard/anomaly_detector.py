"""
Hardware Clock-Speed Spike Detector & Silent-Stream Session Reconciler
Aligned with IEEE ICICNCT 2025 & Production STB Telemetry Architecture.
"""
from typing import Dict, Any, List, Set


class ClockSpeedAnomalyDetector:
    """
    Detects abrupt CPU clock saturation spikes (e.g., 60% -> 100% jump)
    across consecutive telemetry windows for proactive firmware/hardware triage.
    """
    def __init__(self, jump_threshold_pct: float = 35.0, saturation_ceiling_pct: float = 95.0):
        self.jump_threshold_pct = jump_threshold_pct
        self.saturation_ceiling_pct = saturation_ceiling_pct

    def detect_spikes(self, ordered_device_events: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        anomalies = []
        prev_cpu_by_device: Dict[str, float] = {}

        for ev in ordered_device_events:
            dev_id = ev["device_id"]
            curr_cpu = float(ev["cpu_clock_pct"])
            prev_cpu = prev_cpu_by_device.get(dev_id)

            if prev_cpu is not None:
                delta = curr_cpu - prev_cpu
                if delta >= self.jump_threshold_pct and curr_cpu >= self.saturation_ceiling_pct:
                    anomalies.append({
                        "device_id": dev_id,
                        "event_timestamp": ev["event_timestamp"],
                        "previous_cpu_pct": prev_cpu,
                        "current_cpu_pct": curr_cpu,
                        "delta_pct": round(delta, 2),
                        "firmware_version": ev.get("firmware_version", "UNKNOWN"),
                    })
            prev_cpu_by_device[dev_id] = curr_cpu

        return anomalies


class SilentStreamReconciler:
    """
    Cross-reconciles active media streaming sessions (e.g., Conviva QoE logs)
    against internal device heartbeat telemetry to detect 'silent' devices
    that are actively streaming video but failing to emit health telemetry.
    """
    @staticmethod
    def find_silent_streaming_devices(
        active_streaming_device_ids: Set[str],
        reporting_telemetry_device_ids: Set[str],
    ) -> List[str]:
        silent = active_streaming_device_ids - reporting_telemetry_device_ids
        return sorted(silent)
