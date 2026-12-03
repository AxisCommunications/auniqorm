# Copyright (C) 2026 Axis Communications AB, Lund, Sweden
#
# Use of this source code is governed by an MIT-style
# license that can be found in the LICENSE file or at
# https://opensource.org/licenses/MIT.

"""Tests for auniqorm.models — metaclass, registry, and CRUD via SQLite."""

import asyncio

import msgspec
import pytest

from auniqorm import Database
from auniqorm.columns import Column, PrimaryKey
from auniqorm.models import AUniqORMBase, ModelRegistry


class TestAUniqORMBaseMeta:
    def test_table_name_explicit(self):
        class Widget(AUniqORMBase, table="custom_widgets"):
            id: int = PrimaryKey()
            name: str = Column(nullable=False)

        assert Widget.__table_name__ == "custom_widgets"

    def test_table_name_default(self):
        class Gadget(AUniqORMBase):
            id: int = PrimaryKey()

        assert Gadget.__table_name__ == "gadgets"

    def test_model_registered(self):
        class Foo(AUniqORMBase):
            id: int = PrimaryKey()

        assert ModelRegistry.get_model("foos") is Foo

    def test_duplicate_table_raises(self):
        class A(AUniqORMBase, table="dup_table"):
            id: int = PrimaryKey()

        with pytest.raises(ValueError, match="already registered"):

            class B(AUniqORMBase, table="dup_table"):
                id: int = PrimaryKey()

    def test_plain_default_preserved(self):
        class Bar(AUniqORMBase):
            id: int = PrimaryKey()
            status: str = "active"

        # Metaclass wraps the plain default in a Column
        meta = Bar.__column_meta__[1]
        assert isinstance(meta, Column)
        assert meta.default == "active"

    def test_explicit_column_default(self):
        class Ev(AUniqORMBase, table="events_meta"):
            id: int = PrimaryKey()
            ts: str = Column(server_default="now()")

        ts_col = Ev.__column_meta__[1]
        assert isinstance(ts_col, Column)
        assert ts_col.server_default == "now()"


class TestModelRegistry:
    def test_clear(self):
        class Temp(AUniqORMBase):
            id: int = PrimaryKey()

        assert ModelRegistry.get_model("temps") is not None
        ModelRegistry.clear()
        assert ModelRegistry.get_model("temps") is None

    def test_get_models(self):
        class M1(AUniqORMBase):
            id: int = PrimaryKey()

        class M2(AUniqORMBase):
            id: int = PrimaryKey()

        models = ModelRegistry.get_models()
        assert "m1s" in models
        assert "m2s" in models

    def test_unregister(self):
        class Rm(AUniqORMBase):
            id: int = PrimaryKey()

        ModelRegistry.unregister(Rm)
        assert ModelRegistry.get_model("rms") is None

    def test_get_database_none(self):
        assert ModelRegistry.get_database() is None

    async def test_nested_database_context_restores_previous_binding(self):
        class Widget(AUniqORMBase, table="registry_nested_widgets"):
            id: int = PrimaryKey()
            name: str = Column(nullable=False)

        async with Database("sqlite:///:memory:"):
            await Widget(name="first").insert()

            async with Database("sqlite:///:memory:"):
                await Widget(name="second").insert()

            assert await Widget.count(name="first") == 1

    async def test_concurrent_database_contexts_are_isolated(self):
        class Widget(AUniqORMBase, table="registry_concurrent_widgets"):
            id: int = PrimaryKey()
            name: str = Column(nullable=False)

        both_connected = asyncio.Barrier(2)

        async def count_in_own_database(name: str) -> int:
            async with Database("sqlite:///:memory:"):
                await Widget(name=name).insert()
                await both_connected.wait()
                return await Widget.count(name=name)

        assert await asyncio.gather(
            count_in_own_database("first"), count_in_own_database("second")
        ) == [1, 1]


class TestAUniqORMBaseSerialization:
    def test_to_dict(self):
        class Item(AUniqORMBase, table="items_ser"):
            id: int = PrimaryKey()
            label: str = Column(nullable=False)

        item = Item(id=1, label="test")
        d = item.to_dict()
        assert d["id"] == 1
        assert d["label"] == "test"

    def test_from_dict(self):
        class Item2(AUniqORMBase, table="items_ser2"):
            id: int = PrimaryKey()
            label: str = Column(nullable=False)

        item = Item2.from_dict({"id": 2, "label": "hello"})
        assert item.id == 2
        assert item.label == "hello"

    def test_from_row(self):
        class Item3(AUniqORMBase, table="items_ser3"):
            id: int = PrimaryKey()
            label: str = Column(nullable=False)

        item = Item3.from_row({"id": 3, "label": "row"})
        assert item.id == 3
        assert item.label == "row"


class TestFieldDefaults:
    """A fresh instance holds real values, never internal ``Column`` objects."""

    def _model(self):
        class Probe(AUniqORMBase, table="default_probes"):
            id: int = PrimaryKey()
            name: str = Column(nullable=False)
            note: str | None = None
            count: int = 0
            tags: list = list
            seeded: list = Column(default=[1])
            stamp: str = Column(server_default="now()")

        return Probe

    def test_unset_fields_hold_their_defaults(self):
        probe = self._model()(name="a")

        assert probe.note is None
        assert probe.count == 0
        assert probe.tags == []
        assert probe.seeded == [1]

    def test_database_filled_fields_are_unset(self):
        probe = self._model()(name="a")

        assert probe.id is msgspec.UNSET
        assert probe.stamp is msgspec.UNSET
        assert not any(
            isinstance(getattr(probe, field), Column)
            for field in probe.__struct_fields__
        )

    def test_mutable_defaults_are_not_shared(self):
        model = self._model()
        first, second = model(name="a"), model(name="b")
        first.tags.append("x")
        first.seeded.append(2)

        assert second.tags == []
        assert second.seeded == [1]
        assert model.__columns__["seeded"].default == [1]

    def test_encoding_keeps_defaults_and_omits_database_filled_fields(self):
        probe = self._model()(name="a")

        expected = {"name": "a", "note": None, "count": 0, "tags": [], "seeded": [1]}
        assert msgspec.to_builtins(probe) == expected
        assert probe.to_dict() == expected
        assert msgspec.json.decode(msgspec.json.encode(probe)) == expected

    def test_decoding_a_partial_payload_fills_defaults(self):
        probe = msgspec.json.decode(b'{"name": "z"}', type=self._model())

        assert (probe.note, probe.count, probe.tags) == (None, 0, [])
        assert probe.id is msgspec.UNSET

    def test_inherited_fields_keep_their_metadata_and_defaults(self):
        class Base(AUniqORMBase, abstract=True):
            id: int = PrimaryKey()
            created: str = Column(server_default="now()")
            flag: bool = True

        class Child(Base, table="default_children"):
            label: str = Column(nullable=False)

        child = Child(label="x")
        assert child.flag is True
        assert child.id is msgspec.UNSET
        assert Child.__columns__["created"].server_default == "now()"
        assert Child.__columns__["id"].primary_key

    async def test_insert_stores_python_defaults(self, db):
        class Stored(AUniqORMBase, table="default_stored"):
            id: int = PrimaryKey()
            note: str | None = None
            count: int = 5

        await Stored.create_table()
        stored = await Stored().insert()

        found = await Stored.get(id=stored.id)
        assert (found.note, found.count) == (None, 5)
        assert stored.id == found.id
