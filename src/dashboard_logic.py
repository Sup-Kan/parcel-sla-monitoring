"""Small pure helpers for selecting dashboard KPI groups."""

from __future__ import annotations


def kpi_level_for_filters(day: str, region: str, service_type: str) -> tuple[str, list[str]]:
    dims = []
    if day != "Tất cả":
        dims.append("day")
    if region != "Tất cả":
        dims.append("region")
    if service_type != "Tất cả":
        dims.append("service_type")
    levels = {
        (): "overall",
        ("day",): "day",
        ("region",): "region",
        ("service_type",): "service_type",
        ("day", "region"): "day_region",
        ("day", "service_type"): "day_service",
        ("region", "service_type"): "region_service",
        ("day", "region", "service_type"): "day_region_service",
    }
    try:
        return levels[tuple(dims)], dims
    except KeyError as exc:
        raise ValueError(f"Tổ hợp bộ lọc KPI chưa được hỗ trợ: {dims}") from exc
