import json
import struct
from unittest.mock import patch

import numpy as np
import pytest

from fetchgraph.core.context import BaseGraphAgent, ContextPacker
from fetchgraph.core.models import ContextFetchSpec, Plan
from fetchgraph.relational.models import ColumnDescriptor, EntityDescriptor, QueryResult, RowResult
from fetchgraph.relational.providers.base import RelationalDataProvider


class Returned(RelationalDataProvider):
    def __init__(self, rows, name="facts"):
        super().__init__(name, [EntityDescriptor(name="orders", columns=[
            ColumnDescriptor(name="id", type="integer", role="primary_key"),
            ColumnDescriptor(name="amount", type="float"),
        ])], [])
        self.result = QueryResult(rows=[RowResult(entity="orders", data=row) for row in rows])

    def fetch(self, feature_name, selectors=None):
        return self.result


def selectors(reverse=False):
    select = [{"expr": "orders.id", "alias": "k"}, {"expr": "amount", "alias": "v"}]
    return {"op": "query", "root_entity": "orders", "select": select[::-1] if reverse else select}


def index(p, cap=10000, query=None):
    return p.serialize_indexed_table(p.result, selectors() if query is None else query, max_chars=cap)


@pytest.mark.parametrize("dtype", [int, float, np.float64])
@pytest.mark.parametrize("step", [-1, 1])
def test_indexed_table_preserves_order_and_numeric_types_and_marks_ties(dtype, step):
    values = [None, 4, -3, 99, 4, 4, -3, 99, 4, 4, 4, None]
    rows = [{"v": None if v is None else dtype(v), "k": dtype(80 + i * step)} for i, v in enumerate(values)]
    p = Returned(rows)
    text = index(p, query=selectors(reverse=True))
    decoded = json.loads(text)
    assert decoded["columns"] == ["v", "k"]
    key, measure = decoded["key"], decoded["measure"]
    assert key == {"column": "k", "type": dtype.__name__, "first": dtype(80), "step": step, "count": len(rows)}
    assert measure == {"column": "v", "type": dtype.__name__, "values": values}
    for i, row in enumerate(rows):
        assert dtype(key["first"] + i * step) == row["k"]
        assert (None if measure["values"][i] is None else dtype(measure["values"][i])) == row["v"]
    assert decoded["returned_min"] == {"value": -3, "first_key": 80 + 2 * step, "ties": 2}
    assert decoded["returned_max"] == {"value": 99, "first_key": 80 + 3 * step, "ties": 2}
    assert index(p, len(text) - 1, selectors(reverse=True)) is None
    assert index(p, len(text), selectors(reverse=True)) == text


def test_preserves_signed_zero_in_values_and_wide_integral_keys():
    rows = [{"k": 2**61 + i, "v": np.float64(-0.0) if i == 5 else np.float64(i + 0.125)} for i in range(12)]
    decoded = json.loads(index(Returned(rows)))
    assert decoded["key"]["first"] == 2**61
    assert all(struct.pack("!d", v) == struct.pack("!d", raw["v"])
               for v, raw in zip(decoded["measure"]["values"], rows))


@pytest.mark.parametrize("fault", ["gap", "repeat", "nonintegral", "huge_float", "negative_zero_key", "mixed_type",
                                   "bool", "inf", "null_key", "nested", "related", "entity", "no_pk", "no_measure",
                                   "extra_relation", "aggregate", "wrong_projection", "aggregate_alias"])
def test_unproven_or_unrepresentable_projection_retains_preview(fault):
    p = Returned([{"k": i, "v": i * 7} for i in range(12)])
    q = selectors()
    tail = p.result.rows[-1]
    if fault in {"gap", "repeat", "nonintegral", "huge_float", "negative_zero_key", "null_key"}:
        tail.data["k"] = {"gap": 18, "repeat": 10, "nonintegral": 11.5, "huge_float": float(2**55),
                          "negative_zero_key": -0.0, "null_key": None}[fault]
    elif fault in {"mixed_type", "bool", "inf", "nested"}:
        tail.data["v"] = {"mixed_type": 0.0, "bool": True, "inf": float("inf"), "nested": [1]}[fault]
    elif fault == "related":
        tail.related["other"] = {"x": 5}
    elif fault == "entity":
        tail.entity = "unknown"
    elif fault == "no_pk":
        p.entities[0].columns[0].role = None
    elif fault == "no_measure":
        p.entities[0].columns[1].type = "text"
    elif fault == "extra_relation":
        q["relations"] = ["edge"]
    elif fault == "aggregate":
        q["group_by"] = [{"field": "id"}]
    elif fault == "aggregate_alias":
        q["select"][1]["expr"] = "SUM(amount)"
    else:
        q["select"][1]["expr"] = "hidden"
    assert index(p, query=q) is None


def test_redaction_and_custom_complete_serializers_are_authoritative():
    p = Returned([{"k": i, "v": i} for i in range(12)])
    with patch.object(p, "serialize", return_value="mask"):
        assert index(p) is None
    with patch.object(p, "serialize_complete_table", return_value=None):
        assert index(p) is None


def test_reserved_complete_table_precedes_new_fallback_in_packing():
    events = []
    items = []
    # The original complete rendering of the second source fits only when attempted first.
    from fetchgraph.core.models import ContextItem
    for name in ("indexable", "standard"):
        items.append(ContextItem(key=name, raw=None, text=name, tokens=2))

    def standard(item, allowance):
        events.append(("original", item.key))
        return "a" * 48 if item.key == "standard" else None

    def fallback(item, allowance):
        events.append(("fallback", item.key))
        return "b" * 40

    got = ContextPacker(17, lambda _: "").pack(items, complete=standard, fallback=fallback)
    assert [x.text for x in got] == ["indexable", "a" * 48]
    assert events == [("original", "indexable"), ("original", "standard"), ("fallback", "indexable")]


def test_extrema_scope_is_limited_to_the_rows_actually_returned():
    data = [{"k": i, "v": np.float64(i % 4)} for i in range(40)]
    data[-1]["v"] = np.float64(100)
    provider = Returned(data[:30])
    agent = BaseGraphAgent(None, lambda *a: "", lambda x: x, lambda *a: None, {provider.name: provider}, [],
                           ContextPacker(1000, lambda _: "summary"))
    spec = ContextFetchSpec(provider=provider.name, selectors={**selectors(), "limit": 30}, max_tokens=1000)
    item = agent._fetch("returned results", Plan(context_plan=[spec]))[provider.name]
    decoded = json.loads(item.text)
    assert decoded["key"]["count"] == 30 and decoded["returned_max"] == {"value": 3.0, "first_key": 3, "ties": 7}
    assert max(r["v"] for r in data) == 100 and item.raw is provider.result


def test_float_keys_preserve_the_sign_of_zero_and_exact_integer_range():
    negative_zero = [{"k": np.float64(i - 1), "v": i} for i in range(12)]
    negative_zero[1]["k"] = np.float64(-0.0)
    assert index(Returned(negative_zero)) is None
    floating = [{"k": float(2**53 + i), "v": i} for i in range(12)]
    assert index(Returned(floating)) is None
