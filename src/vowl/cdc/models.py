"""Models for a committed change stream."""

from dataclasses import dataclass
from enum import Enum
from typing import Literal


class _Unavailable(Enum):
    VALUE = "unavailable"


UNAVAILABLE = _Unavailable.VALUE
Scalar = bool | int | float | str | None
Value = Scalar | _Unavailable


@dataclass(frozen=True, slots=True)
class Column:
    name: str
    type_oid: int
    type_modifier: int
    is_key: bool


@dataclass(frozen=True, slots=True)
class Relation:
    schema: str
    table: str
    columns: tuple[Column, ...]
    relation_id: int
    replica_identity: str


@dataclass(frozen=True, slots=True)
class Change:
    operation: Literal["insert", "update", "delete"]
    relation: Relation
    key: dict[str, Scalar] | None
    values: dict[str, Value]


@dataclass(frozen=True, slots=True)
class CommittedBatch:
    xid: int
    commit_lsn: int
    end_lsn: int
    changes: tuple[Change, ...]
