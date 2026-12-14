"""Illustrative example pipelines showing distinct DAG topologies on dag_harness."""

from .convergence_loop import CONVERGENCE_SCENARIOS, build_convergence_runner
from .data_pipeline import DATA_SCENARIOS, build_data_runner
from .device_validation import DEVICE_SCENARIOS, build_device_runner
from .release_pipeline import RELEASE_SCENARIOS, build_release_runner

__all__ = [
    "CONVERGENCE_SCENARIOS",
    "DATA_SCENARIOS",
    "DEVICE_SCENARIOS",
    "RELEASE_SCENARIOS",
    "build_convergence_runner",
    "build_data_runner",
    "build_device_runner",
    "build_release_runner",
]
