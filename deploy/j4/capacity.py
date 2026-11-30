"""CPU request accounting for the J4 single-node scheduling preflight."""

from __future__ import annotations

import re
from decimal import Decimal
from math import ceil
from typing import Any

from deploy.j4.overlay import cell_cpu_budget

CPU_QUANTITY = re.compile(
    r"([+]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+))([numkMGTPE]|[eE][+-]?[0-9]{1,2})?"
)
DECIMAL_SCALES = {
    "": 0,
    "n": -9,
    "u": -6,
    "m": -3,
    "k": 3,
    "M": 6,
    "G": 9,
    "T": 12,
    "P": 15,
    "E": 18,
}


def cpu_quantity(value: object) -> Decimal:
    if (
        not isinstance(value, str)
        or len(value) > 32
        or not (match := CPU_QUANTITY.fullmatch(value))
    ):
        raise ValueError("invalid J4 CPU quantity")
    number, suffix = match.groups()
    suffix = suffix or ""
    scale = DECIMAL_SCALES[suffix] if suffix in DECIMAL_SCALES else int(suffix[1:])
    cores = Decimal(number).scaleb(scale)
    if cores > 2**31 - 1:
        raise ValueError("J4 CPU quantity exceeds accounting bounds")
    return cores


def container_request(container: dict[str, Any]) -> Decimal:
    resources = container.get("resources", {})
    requests = resources.get("requests", {})
    return cpu_quantity(requests.get("cpu", resources.get("limits", {}).get("cpu", "0")))


def pod_cpu_millicores(spec: dict[str, Any]) -> int:
    app = sum((container_request(container) for container in spec["containers"]), Decimal(0))
    sidecars = init_peak = Decimal(0)
    for init in spec.get("initContainers", []):
        cpu = container_request(init)
        init_peak = max(init_peak, sidecars + cpu)
        if init.get("restartPolicy") == "Always":
            sidecars += cpu
    total = max(app + sidecars, init_peak)
    pod_cpu = spec.get("resources", {}).get("requests", {}).get("cpu")
    if pod_cpu is not None:
        total = cpu_quantity(pod_cpu)
    total += cpu_quantity(spec.get("overhead", {}).get("cpu", "0"))
    return ceil(total * 1000)


class CellCpuUnschedulable(ValueError):
    reason = "J4_CELL_CPU_UNSCHEDULABLE"

    def __init__(self, capacity: dict[str, int]) -> None:
        self.capacity = capacity
        super().__init__(
            f"{self.reason}: required {capacity['required_millicores']}m, "
            f"available {capacity['available_millicores']}m"
        )


def require_cell_cpu(allocatable: str, pods: list[dict[str, Any]]) -> dict[str, int]:
    node_cpu = ceil(cpu_quantity(allocatable) * 1000)
    existing = sum(
        pod_cpu_millicores(pod["spec"])
        for pod in pods
        if pod.get("status", {}).get("phase") not in {"Succeeded", "Failed"}
    )
    cell, replacement = cell_cpu_budget()
    capacity = {
        "allocatable_millicores": node_cpu,
        "existing_requests_millicores": existing,
        "cell_requests_millicores": cell,
        "replacement_millicores": replacement,
        "required_millicores": cell + replacement,
        "available_millicores": max(0, node_cpu - existing),
    }
    if capacity["required_millicores"] > capacity["available_millicores"]:
        raise CellCpuUnschedulable(capacity)
    return capacity
