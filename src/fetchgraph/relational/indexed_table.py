"""Lossless encoding for a returned numeric column indexed by consecutive integral keys."""
from __future__ import annotations

import json
import math

import numpy as np

from .models import QueryResult


def indexed_table(obj: QueryResult, key: str, measure: str, max_chars: int) -> str | None:
    rows = obj.rows
    if len(rows) <= 10 or 2 * len(rows) > max_chars:
        return None
    first = rows[0]
    columns = tuple(first.data)
    if set(columns) != {key, measure} or len(key) + len(measure) > max_chars:
        return None
    types = {int: "int", float: "float", np.float64: "float64"}
    key_type = type(first.data[key])
    if key_type not in types:
        return None

    # Bound the accumulated JSON cells before constructing the final envelope.
    values: list[int | float | None] = []
    used = 0
    value_type = None
    start = step = 0
    low = high = None
    low_key = high_key = None
    low_ties = high_ties = 0
    for index, row in enumerate(rows):
        if row.entity != first.entity or row.related or tuple(row.data) != columns:
            return None
        k, value = row.data[key], row.data[measure]
        if type(k) is not key_type:
            return None
        if key_type is int:
            if k.bit_length() > max_chars * 4:
                return None
        else:
            k = float(k)
            # Each reconstructed key must be exactly representable, including its sign of zero.
            if (not k.is_integer() or abs(k) >= 2**53 or (k == 0 and math.copysign(1, k) < 0)):
                return None
        if index == 0:
            start = k
        elif index == 1:
            step = int(k - start)
            if step not in (-1, 1):
                return None
        elif k != start + index * step:
            return None

        if value is not None:
            kind = type(value)
            if kind not in types or (value_type is not None and kind is not value_type):
                return None
            value_type = kind
            if kind is int:
                if value.bit_length() > max_chars * 4:
                    return None
            else:
                # NumPy float64 and Python float use the same binary64 value.
                value = float(value)
                if not math.isfinite(value):
                    return None
            if low is None or value < low:
                low, low_key, low_ties = value, k, 1
            elif value == low:
                low_ties += 1
            if high is None or value > high:
                high, high_key, high_ties = value, k, 1
            elif value == high:
                high_ties += 1
        try:
            cell = json.dumps(value, allow_nan=False)
        except ValueError:
            return None
        used += len(cell) + 1
        if used > max_chars:
            return None
        values.append(value)

    if value_type is None:
        return None
    header = {"columns": columns, "key": {"column": key, "type": types[key_type], "first": start,
                                         "step": step, "count": len(rows)},
              "returned_min": {"value": low, "first_key": low_key, "ties": low_ties},
              "returned_max": {"value": high, "first_key": high_key, "ties": high_ties},
              "measure": {"column": measure, "type": types[value_type], "values": values}}
    try:
        text = json.dumps(header, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
        text.encode("utf-8")
    except ValueError:
        return None
    return text if len(text) <= max_chars else None
