import math
import sqlite3

import pytest

from fetchgraph.relational import (
    ColumnDescriptor, EntityDescriptor, RelationDescriptor, RelationJoin, SqlRelationalDataProvider,
)


def entity(name, *columns):
    return EntityDescriptor(name=name, columns=[ColumnDescriptor(name=col) for col in columns])


def median(provider, **selectors):
    result = provider.fetch("median", {"op": "query", "root_entity": "samples",
                                      "aggregations": [{"field": "value", "agg": "median"}], **selectors})
    return result.aggregations["median_value"].value


@pytest.fixture
def sample():
    with sqlite3.connect(":memory:") as db:
        db.execute('CREATE TABLE samples(id INTEGER, value, bucket TEXT)')
        provider = SqlRelationalDataProvider("sql", [entity("samples", "id", "value", "bucket")], [], db)
        yield db, provider


@pytest.mark.parametrize(("values", "expected"), [
    ([], None), ([None, None], None), ([8], 8.0), ([1, 8, 9], 8.0),
    ([8, 9, None, 7, 1], 7.5), ([0, 3, 3, 3, 99], 3.0),
    ([1e308, 1e308], 1e308), ([-1e308, 1e308], 0.0),
])
def test_numeric_median(sample, values, expected):
    db, provider = sample
    db.executemany("INSERT INTO samples(value) VALUES (?)", [(v,) for v in values])
    if any(row[0] == "median" for row in db.execute("PRAGMA function_list")):
        # An optional native extension owns its floating-point implementation.
        expected, = db.execute("SELECT MEDIAN(value) FROM samples").fetchone()
    assert median(provider) == expected


@pytest.mark.parametrize("invalid", ["1", "other", b"2", math.inf, -math.inf])
def test_median_rejects_non_numeric_and_infinity(sample, invalid):
    db, provider = sample
    db.executemany("INSERT INTO samples(value) VALUES (?)", [(1,), (invalid,), (3,)])
    with pytest.raises(sqlite3.OperationalError):
        median(provider)
    assert median(provider, filters={"field": "value", "op": "=", "value": 3}) == 3


def test_filtered_grouped_median_preserves_join_multiplicity_and_sibling_aggregates(sample):
    db, _ = sample
    db.executemany("INSERT INTO samples VALUES (?,?,?)", [
        (1, 1, "A"), (2, 20, "A"), (3, 100, "B"), (4, None, None), (5, 99, "A")])
    db.execute("CREATE TABLE deliveries(sample_id INTEGER)")
    db.executemany("INSERT INTO deliveries VALUES (?)", [(1,), (1,), (1,), (2,), (3,), (4,), (5,)])
    join = RelationDescriptor(name="deliveries", from_entity="samples", to_entity="deliveries",
                              join=RelationJoin(from_entity="samples", from_column="id",
                                                to_entity="deliveries", to_column="sample_id"))
    p = SqlRelationalDataProvider("s", [entity("samples", "id", "value", "bucket"),
                                       entity("deliveries", "sample_id")], [join], db)
    result = p.fetch("groups", {"op": "query", "root_entity": "samples", "relations": ["deliveries"],
                               "group_by": [{"field": "bucket"}],
                               "filters": {"field": "id", "op": "<", "value": 5},
                               "aggregations": [{"agg": "median", "field": "value", "alias": "m"},
                                                {"agg": "avg", "field": "value", "alias": "a"},
                                                {"agg": "count", "field": "id", "alias": "n"}]})
    assert {row.data["bucket"]: (row.data["m"], row.data["a"], row.data["n"]) for row in result.rows} == {
        "A": (1, 5.75, 4), "B": (100, 100, 1), None: (None, None, 1)}


def test_host_median_remains_authoritative_after_fallback(sample):
    db, provider = sample
    db.execute("INSERT INTO samples(value) VALUES (4)")
    assert median(provider) == 4
    db.create_aggregate("median", 1, HostMedian)
    assert median(provider) == 91
    assert db.execute("SELECT median(4)").fetchone() == (91,)


class HostMedian:
    def step(self, value):
        pass

    def finalize(self):
        return 91


def test_existing_host_median_is_passed_through(sample):
    db, provider = sample
    db.create_aggregate("median", 1, HostMedian)
    db.execute("INSERT INTO samples(value) VALUES (5)")
    before = db.execute("PRAGMA function_list").fetchall()
    assert median(provider) == 91
    assert db.execute("PRAGMA function_list").fetchall() == before


def test_non_sqlite_dbapi_keeps_native_statement(sample):
    db, original = sample
    db.create_aggregate("median", 1, HostMedian)
    db.execute("INSERT INTO samples(value) VALUES (5)")

    class Adapter:
        def cursor(self):
            return db.cursor()

    provider = SqlRelationalDataProvider("wrapped", original.entities, [], Adapter())
    assert median(provider) == 91


def test_fallback_is_lazy_reused_and_preserves_a_host_name_collision(sample, monkeypatch):
    from uuid import UUID
    from fetchgraph.relational.providers import sql_provider

    db, provider = sample
    ids = iter([UUID(int=1), UUID(int=2)])
    occupied = "fetchgraph_median_" + UUID(int=1).hex
    db.create_function(occupied, 1, lambda x: 81)
    monkeypatch.setattr(sql_provider.uuid, "uuid4", lambda: next(ids))
    db.execute("INSERT INTO samples(value) VALUES (36)")
    before = set(db.execute("PRAGMA function_list"))
    provider.fetch("ordinary", {"op": "query", "root_entity": "samples"})
    assert set(db.execute("PRAGMA function_list")) == before
    if any(row[0] == "median" for row in before):
        pytest.skip("runtime provides MEDIAN natively")
    other = SqlRelationalDataProvider("second", provider.entities, [], db)
    assert median(provider) == median(provider) == median(other) == 36
    assert len(set(db.execute("PRAGMA function_list")) - before) == 1
    assert db.execute(f"SELECT {occupied}(0)").fetchone() == (81,)
    with pytest.raises(sqlite3.OperationalError, match="no such function"):
        db.execute("SELECT MEDIAN(0)")


def test_host_median_failures_are_not_swallowed(sample):
    db, provider = sample

    class Broken(HostMedian):
        def step(self, value):
            raise ArithmeticError("host rejection")

    db.create_aggregate("MEDIAN", 1, Broken)
    db.execute("INSERT INTO samples(value) VALUES (5)")
    before = set(db.execute("PRAGMA function_list"))
    with pytest.raises(sqlite3.OperationalError):
        median(provider)
    assert set(db.execute("PRAGMA function_list")) == before



def test_registration_is_released_on_connection_close():
    import weakref
    from fetchgraph.relational.providers.sql_provider import _median_registrations

    db = sqlite3.connect(":memory:")
    db.execute("CREATE TABLE samples(value REAL)")
    db.execute("INSERT INTO samples VALUES (1)")
    provider = SqlRelationalDataProvider("s", [entity("samples", "value")], [], db)
    assert median(provider) == 1
    if id(db) not in _median_registrations:
        db.close()
        pytest.skip("runtime provides MEDIAN natively")
    factory = weakref.ref(_median_registrations[id(db)])
    db.close()
    assert factory() is None and id(db) not in _median_registrations



def test_other_host_arity_is_preserved(sample):
    db, provider = sample
    db.create_function("median", 2, lambda x, y: 88)
    db.execute("INSERT INTO samples(value) VALUES (11)")
    assert median(provider) == 11
    assert db.execute("SELECT median(1,2)").fetchone() == (88,)


def test_authorization_failure_propagates(sample):
    db, provider = sample
    db.create_aggregate("median", 1, HostMedian)
    db.set_authorizer(lambda op, obj, field, *rest: sqlite3.SQLITE_DENY
                      if op == sqlite3.SQLITE_FUNCTION and field == "median" else sqlite3.SQLITE_OK)
    with pytest.raises(sqlite3.DatabaseError, match="not authorized"):
        median(provider)
