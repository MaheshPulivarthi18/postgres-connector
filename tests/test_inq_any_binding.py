"""inq / nin bind the list as one array parameter, so long lists work past asyncpg's 32,767-argument limit."""

import pytest

from postgres_connector import Field, JSONField, PostgreSQLModel
from postgres_connector.query_builder import QueryBuilder
from postgres_connector.types import FilterOptions


class LongListUser(PostgreSQLModel):
    __table__ = "ll_users"
    id: int = Field(primary_key=True)
    name: str = Field()
    age: int = Field(nullable=True)
    tags: list = JSONField(nullable=True)


def _builder():
    return QueryBuilder(LongListUser.__table__, LongListUser._fields)


def test_inq_binds_one_array_parameter():
    ids = list(range(40000))
    sql, params = _builder().build_select(FilterOptions(where={"id": {"inq": ids}}))
    assert sql.endswith('WHERE "ll_users"."id" = ANY($1)'), sql
    assert params == [ids]


def test_nin_binds_one_array_parameter():
    ids = list(range(40000))
    sql, params = _builder().build_select(FilterOptions(where={"id": {"nin": ids}}))
    assert sql.endswith('WHERE NOT ("ll_users"."id" = ANY($1))'), sql
    assert params == [ids]


def test_inq_on_a_json_field_keeps_one_placeholder_per_candidate():
    candidates = [["a", "b"], ["c"]]
    sql, params = _builder().build_select(FilterOptions(where={"tags": {"inq": candidates}}))
    assert sql.endswith('WHERE "ll_users"."tags" IN ($1, $2)'), sql
    assert params == candidates


def test_nin_on_a_json_field_keeps_one_placeholder_per_candidate():
    candidates = [["a", "b"], None]
    sql, params = _builder().build_select(FilterOptions(where={"tags": {"nin": candidates}}))
    assert sql.endswith('WHERE ("ll_users"."tags" NOT IN ($1) AND "ll_users"."tags" IS NOT NULL)'), sql
    assert params == [["a", "b"]]

class ImplicitJsonUser(PostgreSQLModel):
    __table__ = "ij_users"
    id: int = Field(primary_key=True)
    tags: list = Field(nullable=True)
    meta: dict = Field(nullable=True)


def test_inq_on_an_implicit_json_field_keeps_one_placeholder_per_candidate():
    candidates = [["a", "b"], ["c"]]
    sql, params = QueryBuilder(
        ImplicitJsonUser.__table__, ImplicitJsonUser._fields
    ).build_select(FilterOptions(where={"tags": {"inq": candidates}}))
    assert sql.endswith('WHERE "ij_users"."tags" IN ($1, $2)'), sql
    assert params == candidates

    candidates = [{"a": 1}, {"b": 2}]
    sql, params = QueryBuilder(
        ImplicitJsonUser.__table__, ImplicitJsonUser._fields
    ).build_select(FilterOptions(where={"meta": {"inq": candidates}}))
    assert sql.endswith('WHERE "ij_users"."meta" IN ($1, $2)'), sql
    assert params == candidates


def test_nin_on_an_implicit_json_field_keeps_one_placeholder_per_candidate():
    candidates = [["a", "b"], None]
    sql, params = QueryBuilder(
        ImplicitJsonUser.__table__, ImplicitJsonUser._fields
    ).build_select(FilterOptions(where={"tags": {"nin": candidates}}))
    assert sql.endswith(
        'WHERE ("ij_users"."tags" NOT IN ($1) AND "ij_users"."tags" IS NOT NULL)'
    ), sql
    assert params == [["a", "b"]]


@pytest.fixture
async def users(connector):
    await connector.raw_execute("DROP TABLE IF EXISTS ll_users")
    await connector.migrate()
    await connector.create_many(
        LongListUser,
        [
            {"id": 1, "name": "a", "age": 1},
            {"id": 2, "name": "b", "age": None},
            {"id": 3, "name": "c", "age": 3},
        ],
    )
    yield
    await connector.raw_execute("DROP TABLE IF EXISTS ll_users")


async def test_find_with_more_than_32767_ids(connector, users):
    rows = await connector.find(
        LongListUser, {"where": {"id": {"inq": list(range(32768))}}, "order": ["id ASC"]}
    )
    assert [r.id for r in rows] == [1, 2, 3]


async def test_count_with_more_than_32767_ids(connector, users):
    assert await connector.count(LongListUser, {"id": {"inq": list(range(1, 40001))}}) == 3
    assert await connector.count(LongListUser, {"id": {"nin": list(range(1, 40001))}}) == 0


async def test_update_all_and_delete_all_with_long_id_lists(connector, users):
    updated = await connector.update_all(
        LongListUser, {"id": {"inq": list(range(32768))}}, {"name": "z"}
    )
    assert updated == 3
    deleted = await connector.delete_all(LongListUser, {"id": {"nin": list(range(1, 32769))}})
    assert deleted == 0
    deleted = await connector.delete_all(LongListUser, {"id": {"inq": list(range(32768))}})
    assert deleted == 3
