import json
from decimal import Decimal
from unittest.mock import patch

import pytest

from fetchgraph.core.context import BaseGraphAgent, ContextPacker
from fetchgraph.core.models import ContextFetchSpec, Plan
from fetchgraph.relational.models import AggregationResult, QueryResult, RowResult
from fetchgraph.relational.providers.base import RelationalDataProvider


class Rows(RelationalDataProvider):
    def __init__(self, name, data):
        super().__init__(name, [], [])
        self.result = QueryResult(rows=[RowResult(entity="items", data=record) for record in data])

    def fetch(self, feature_name, selectors=None):
        return self.result


class Text:
    name = "memo"

    def fetch(self, feature_name, selectors=None):
        return "m" * 480

    def serialize(self, result):
        return result


def fetch(providers, *, cap=2000, packer=None, row_cap=None):
    agent = BaseGraphAgent(
        None, lambda *args: "", lambda raw: raw, lambda *args: None,
        {p.name: p for p in providers}, [], packer or ContextPacker(cap, lambda text: "summary"),
    )
    return agent._fetch("items", Plan(context_plan=[
        ContextFetchSpec(provider=p.name, max_tokens=row_cap if isinstance(p, Rows) else None)
        for p in providers
    ]))


def test_complete_rows_recover_value_outside_preview():
    data = [{"id": i, "qty": (i * 7) % 43} for i in range(333)]
    data[222]["qty"] = 64
    provider = Rows("items", data)
    item = fetch([provider], row_cap=2000)["items"]
    table = json.loads(item.text)
    assert table == {"returned_rows": len(data), "columns": ["id", "qty"], "rows": [list(row.values()) for row in data]}
    assert max(row[1] for row in table["rows"]) == 64
    assert item.raw is provider.result and item.tokens == len(item.text) // 4


def test_complete_table_preserves_rows_and_a_separate_scalar_summary():
    provider = Rows("items", [{"id": i} for i in range(20)])
    provider.result.aggregations["total"] = AggregationResult(key="total", value=100)
    item = fetch([provider], row_cap=2000)["items"]
    table = json.loads(item.text)
    assert table == {
        "returned_rows": 20, "columns": ["id"], "rows": [[i] for i in range(20)],
        "aggregations": [["total", 100]],
    }


def test_complete_page_retains_the_known_number_of_matching_groups():
    provider = Rows("items", [{"id": i} for i in range(20)])
    provider.result.meta["matched_groups"] = 388
    assert "Matched groups before pagination = 388" in provider.serialize(provider.result)
    page = json.loads(fetch([provider])["items"].text)
    assert page["returned_rows"] == len(page["rows"]) == 20
    assert page["matched_groups"] == 388
    provider.result.meta["matched_groups"] = 20
    assert "matched_groups" not in json.loads(fetch([provider])["items"].text)


def test_compact_rows_preserve_keys_types_duplicates_and_order():
    data = [{'k"\\\n': n, "слово": text} for n, text in
            [(None, "a\nb"), (False, "雪"), (0, "\\"), (1.5, ""), (2**61 + 1, "q")] * 3]
    provider = Rows("items", data)
    table = json.loads(fetch([provider])["items"].text)
    assert table["columns"] == list(data[0])
    assert table["rows"] == [list(row.values()) for row in data]
    assert [type(row[0]) for row in table["rows"]] == [type(next(iter(row.values()))) for row in data]


def test_complete_rows_must_fit_after_reserving_other_packed_sources():
    provider = Rows("items", [{"id": i, "qty": i * 2} for i in range(95)])
    preview = provider.serialize(provider.result)
    full = fetch([provider])["items"]
    required = full.tokens + len("m" * 480) // 4
    short = fetch([provider, Text()], cap=required-1)
    exact = fetch([provider, Text()], cap=required)
    assert short["items"].text == preview
    assert short["memo"].text == exact["memo"].text == "m" * 480
    assert exact["items"].text == full.text
    assert list(short) == list(exact)
    assert fetch([provider], row_cap=full.tokens-1)["items"].text == preview
    assert fetch([provider], row_cap=full.tokens)["items"].text == full.text


def test_two_relations_share_remaining_budget():
    data = [{"id": i} for i in range(70)]
    first, second = Rows("one", data), Rows("two", data)
    budget = fetch([first])["one"].tokens + len(second.serialize(second.result)) // 4
    result = fetch([first, second], cap=budget)
    assert len(json.loads(result["one"].text)["rows"]) == 70
    assert result["two"].text == second.serialize(second.result)
    assert sum(item.tokens for item in result.values()) <= budget


@pytest.mark.parametrize("bad", [float("nan"), float("inf"), Decimal("0.1"), b"raw", [], {"a": 3}, "\ud800"])
def test_unrepresentable_tail_retains_preview(bad):
    data = [{"field": i} for i in range(10)] + [{"field": bad}]
    p = Rows("items", data)
    assert fetch([p])["items"].text == p.serialize(p.result)


@pytest.mark.parametrize("shape", ["fields", "key_order", "related", "entity", "unsupported_aggregation", "short"])
def test_ineligible_result_shapes_retain_preview(shape):
    p = Rows("items", [{"x": 1, "y": 2} for _ in range(12)])
    last = p.result.rows[-1]
    if shape == "fields":
        last.data = {"x": 1, "z": 2}
    elif shape == "key_order":
        last.data = {"y": 2, "x": 1}
    elif shape == "related":
        last.related = {"private": {"x": 1}}
    elif shape == "entity":
        last.entity = "other"
    elif shape == "unsupported_aggregation":
        p.result.aggregations = {"n": AggregationResult(key="n", value=Decimal("0.1"))}
    else:
        p.result.rows = p.result.rows[:10]
    assert fetch([p])["items"].text == p.serialize(p.result)


def test_custom_serializers_and_packer_are_authoritative():
    class Redacted(Rows):
        def serialize(self, obj):
            return "redacted"

    class CustomPacker(ContextPacker):
        def pack(self, items):
            items[0].text = "custom"
            return items

    data = [{"field": "private"} for _ in range(12)]
    assert fetch([Redacted("items", data)])["items"].text == "redacted"
    p = Rows("items", data)
    assert fetch([p], packer=CustomPacker(2000, lambda s: s))["items"].text == "custom"
    with patch.object(RelationalDataProvider, "serialize", lambda self, obj: "policy"):
        assert fetch([p])["items"].text == "policy"


def test_summarized_item_keeps_summary():
    p = Rows("items", [{"very" * 100: 1} for _ in range(11)])
    assert fetch([p], cap=20)["items"].text == "summary"


def test_oversized_tail_is_never_encoded():
    huge = "x" * 100000
    p = Rows("items", [{"field": i} for i in range(10)] + [{"field": huge}])
    dumps = json.dumps

    def bounded(value, **kwargs):
        assert value is not huge
        return dumps(value, **kwargs)

    with patch("fetchgraph.relational.providers.base.json.dumps", bounded):
        assert p.serialize_complete_table(p.result, max_chars=256) is None
