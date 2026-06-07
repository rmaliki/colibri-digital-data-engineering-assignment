"""Tunable pipeline parameters.

These map 1:1 to Declarative Pipeline / Job configuration values so the same
defaults are used by local tests and by the deployed bundle. They can be
overridden per environment via the bundle ``variables`` block.
"""
from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class PipelineConfig:
    # Aggregation/anomaly window. The brief suggests 24h; we key on calendar day.
    period: str = "day"
    # Number of standard deviations beyond which a reading is an anomaly.
    anomaly_sigma: float = 2.0
    # A turbine/period needs at least this many readings before we trust its
    # mean/stddev enough to flag anomalies (avoids false positives on sparse days
    # caused by sensor dropouts).
    min_readings_for_anomaly: int = 5
    # Valid turbine id range for the farm (15 turbines across 3 groups of 5).
    min_turbine_id: int = 1
    max_turbine_id: int = 15


DEFAULT_CONFIG = PipelineConfig()
