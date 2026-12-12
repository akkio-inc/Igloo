"""The cost section: what the source spent, against what Igloo would.

Every figure is labeled measured (read from the source's billing or
history) or estimated (worked out here, from prices in bench/pricing.toml
and the replay's times).
"""

from __future__ import annotations

from .sources.databricks import dbu_rate

HOURS_PER_MONTH = 730


def unit_price(pricing: dict, source: str) -> float | None:
    if source == "snowflake":
        return pricing.get("snowflake", {}).get("price_per_credit")
    return pricing.get("databricks", {}).get("price_per_dbu")


def size_rate(pricing: dict, source: str, size: str | None) -> float | None:
    """Credits or DBUs an hour for a warehouse of this size (Snowflake: Gen1)."""
    if not size:
        return None
    if source == "snowflake":
        return pricing.get("snowflake", {}).get("credits_per_hour", {}).get(size)
    return dbu_rate(pricing, {"size": size})[0]


def _estimate(shape, pricing, source) -> tuple[float | None, bool]:
    """Only the busy time without credits. Do not average distinct rates."""
    total = 0.0
    priced = partial = False
    for wh in shape.warehouse_usage:
        ms = wh.get("execution_ms") or 0
        if ms <= 0:
            continue
        rate = (dbu_rate(pricing, wh)[0] if source == "databricks"
                else size_rate(pricing, source, wh.get("size")))
        if rate is None:
            partial = True
            continue
        priced = True
        total += ms / 3_600_000 * rate
    return (None if partial and not priced else total), partial


def shape_source_cost(shape, pricing: dict, source: str) -> tuple[float | None, str]:
    measured = shape.credits
    estimate, partial = _estimate(shape, pricing, source)
    if shape.attributed_executions is None or partial:
        if measured is None and estimate is None:
            return None, "unknown"
        return (measured or 0.0) + (estimate or 0.0), "partial"
    if measured is None:
        return estimate, "estimated"
    if shape.attributed_executions == shape.executions:
        return measured, "measured"
    return measured + estimate, "measured + estimated"


def section(shapes, results: dict, spend, pricing: dict, source: str, unit: str, period_hours: float,
            igloo_machine: str | None, igloo_price: float | None, meter) -> dict:
    price = unit_price(pricing, source)
    ran = [s for s in shapes if results[s.id].best is not None and results[s.id].best.seconds is not None]
    src_units, labels, src_hours = 0.0, set(), 0.0
    measured, estimated = 0.0, 0.0
    for s in ran:
        units, label = shape_source_cost(s, pricing, source)
        labels.add(label)
        if units is not None:
            src_units += units
            measured += s.credits or 0
            estimated += units - (s.credits or 0)
        src_hours += s.execution_ms_total / 3_600_000
    igloo_hours = sum(results[s.id].best.seconds * s.executions for s in ran) / 3600
    attributed = [s.credits for s in shapes if s.credits is not None]
    executions = sum(s.executions for s in shapes)
    covered = (sum(s.attributed_executions for s in shapes)
               if all(s.attributed_executions is not None for s in shapes) else None)
    if not labels or labels == {"unknown"}:
        label, src_units = "unknown", None
    elif labels & {"unknown", "partial"}:
        label = "partial"
    else:
        label = next(iter(labels)) if len(labels) == 1 else "measured + estimated"
    out = {
        # What the source attributed to the extracted workload's executions
        # (Snowflake's QUERY_ATTRIBUTION_HISTORY): their compute, without
        # the warehouses' idle time.
        "workload_attributed": {
            "total": sum(attributed) if attributed else None,
            "dollars": sum(attributed) * price if attributed and price else None,
            "shapes": len(attributed),
            "label": ("measured" if covered == executions else "partial") if attributed else "unavailable",
            "executions": executions,
            "attributed_executions": covered,
            "unattributed_executions": executions - covered if covered is not None else None,
            "attributed_ms": sum(s.attributed_ms for s in shapes) if covered is not None else None,
            "unattributed_ms": (sum(s.execution_ms_total - s.attributed_ms for s in shapes)
                                if covered is not None else None),
        },
        "unit": unit,
        "price_per_unit": price,
        "source_spend": {
            "label": "measured" if spend and spend.total is not None else "unavailable",
            "total": spend.total if spend else None,
            "dollars": (spend.total * price) if spend and spend.total is not None and price else None,
            "by_warehouse": spend.by_warehouse if spend else {},
            "source": spend.source if spend else None,
            "note": spend.note if spend else "the source was not read",
        },
        "replayed": {
            "shapes": len(ran),
            "executions": sum(s.executions for s in ran),
            "source_hours": src_hours,
            "source_hours_label": "measured",
            "source_units": src_units,
            "source_units_measured": measured,
            "source_units_estimated": estimated,
            "source_units_label": label,
            "source_dollars": src_units * price if src_units is not None and price else None,
            "igloo_hours": igloo_hours,
            "igloo_hours_label": "estimated",
            "igloo_dollars": igloo_hours * igloo_price if igloo_price is not None else None,
        },
        "igloo": {
            "machine": igloo_machine,
            "price_per_hour": igloo_price,
            "period_hours": period_hours,
            "always_on_dollars": igloo_price * period_hours if igloo_price is not None else None,
            "label": "estimated",
        },
        "tool": meter.to_dict() if meter else None,
    }
    return out
