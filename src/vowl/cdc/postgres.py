"""Single-table PostgreSQL logical replication using pgoutput v1."""

from __future__ import annotations

from collections.abc import Sequence
from math import isfinite
from select import select
from struct import calcsize, pack, unpack_from
from time import monotonic, time_ns
from types import TracebackType
from typing import TYPE_CHECKING, Literal, Self

from vowl.cdc.models import UNAVAILABLE, Change, Column, CommittedBatch, Relation, Scalar, Value

if TYPE_CHECKING:
    from psycopg.pq.abc import PGconn

_INT_OIDS = {20: 64, 21: 16, 23: 32}
_FLOAT_OIDS = {700, 701}
_TEXT_OIDS = {25, 1042, 1043, 2950}
_SCALAR_OIDS = {16, *_INT_OIDS, *_FLOAT_OIDS, *_TEXT_OIDS}
_OPERATIONS: dict[bytes, Literal["insert", "update", "delete"]] = {b"I": "insert", b"U": "update", b"D": "delete"}
_FEEDBACK_INTERVAL = 10.0
_PG_EPOCH_MICROSECONDS = 946_684_800_000_000


class CDCDecodeError(ValueError):
    """The pgoutput transaction could not be decoded safely."""


class _Payload:
    def __init__(self, data: bytes) -> None:
        self.data = data
        self.pos = 0

    def take(self, size: int, *, skip: bool = False) -> bytes:
        end = self.pos + size
        if end > len(self.data):
            raise CDCDecodeError("Truncated pgoutput message")
        start, self.pos = self.pos, end
        return b"" if skip else self.data[start:end]

    def number(self, fmt: str) -> int:
        fmt = "!" + fmt
        return unpack_from(fmt, self.take(calcsize(fmt)))[0]

    def string(self) -> str:
        end = self.data.find(b"\0", self.pos)
        if end < 0:
            raise CDCDecodeError("Unterminated pgoutput string")
        text = self.take(end - self.pos).decode("utf-8")
        self.pos += 1
        return text


class _PgoutputDecoder:
    def __init__(self, schema: str, table: str, projection: Sequence[str], max_buffer_bytes: int) -> None:
        self.target = schema, table
        self.projection = tuple(dict.fromkeys(projection))
        self._projected = frozenset(projection)
        self.max_buffer_bytes = max_buffer_bytes
        self._relations: dict[int, Relation] = {}
        self._xid: int | None = None
        self._final_lsn = 0
        self._buffer_bytes = 0
        self._changes: list[Change] = []

    def feed(self, payload: bytes) -> CommittedBatch | None:
        """Consume one logical payload; the caller must discard the decoder on error."""
        data = _Payload(payload)
        kind = data.take(1)
        if kind == b"B" or self._xid is not None:
            self._buffer_bytes += len(payload)
            if self._buffer_bytes > self.max_buffer_bytes:
                raise CDCDecodeError(f"pgoutput transaction exceeds the {self.max_buffer_bytes}-byte buffer limit")
        batch = None
        try:
            if kind == b"B":
                if self._xid is not None:
                    raise CDCDecodeError("pgoutput BEGIN before the preceding COMMIT")
                self._final_lsn = data.number("Q")
                data.take(8, skip=True)  # commit timestamp
                self._xid = data.number("I")
            elif kind == b"C":
                if self._xid is None or data.take(1) != b"\0":
                    raise CDCDecodeError("Unexpected pgoutput COMMIT")
                commit_lsn = data.number("Q")
                end_lsn = data.number("Q")
                data.take(8, skip=True)  # commit timestamp
                if not 0 < commit_lsn == self._final_lsn < end_lsn:
                    raise CDCDecodeError("Invalid pgoutput transaction LSNs")
                batch = CommittedBatch(self._xid, commit_lsn, end_lsn, tuple(self._changes))
                self._xid = None
                self._buffer_bytes = 0
                self._changes.clear()
            elif kind == b"R":
                self._read_relation(data)
            elif kind in _OPERATIONS:
                if self._xid is None:
                    raise CDCDecodeError("pgoutput row change outside a transaction")
                self._changes.append(self._read_change(kind, data))
            elif kind in (b"Y", b"O"):
                # Type definitions and replication origins do not affect these scalar conversions.
                data.take(4 if kind == b"Y" else 8, skip=True)
                data.string()
                if kind == b"Y":
                    data.string()
            else:
                raise CDCDecodeError(f"Unsupported pgoutput message {kind!r}")
        except UnicodeError as error:
            raise CDCDecodeError("Invalid UTF-8 in pgoutput message") from error
        if data.pos != len(payload):
            raise CDCDecodeError("Unexpected trailing bytes in pgoutput message")
        return batch

    def _read_relation(self, data: _Payload) -> None:
        relation_id = data.number("I")
        schema, table = data.string() or "pg_catalog", data.string()
        if (schema, table) != self.target:
            raise CDCDecodeError(f"Unexpected published table {schema}.{table}; use a single-table publication")
        identity = data.take(1)
        if identity not in (b"d", b"i", b"f", b"n"):
            raise CDCDecodeError(f"Invalid replica identity {identity!r}")
        columns: list[Column] = []
        for _ in range(data.number("H")):
            flags = data.number("B")
            name, type_oid, typmod = data.string(), data.number("I"), data.number("i")
            if flags not in (0, 1):
                raise CDCDecodeError(f"Unknown pgoutput flags for column {name!r}")
            if name in self._projected and type_oid not in _SCALAR_OIDS:
                raise CDCDecodeError(f"Unsupported projected column {name!r}: PostgreSQL type OID {type_oid}")
            columns.append(Column(name, type_oid, typmod, bool(flags)))
        self._relations[relation_id] = Relation(schema, table, tuple(columns), relation_id, identity.decode("ascii"))

    def _read_change(self, kind: bytes, data: _Payload) -> Change:
        relation_id = data.number("I")
        if (relation := self._relations.get(relation_id)) is None:
            raise CDCDecodeError(f"Missing pgoutput relation metadata for OID {relation_id}")
        marker = data.take(1)
        key_columns = {c.name for c in relation.columns if c.is_key and relation.replica_identity in ("d", "i")}
        old_key = None
        if kind in (b"U", b"D") and marker in (b"K", b"O"):
            old_key = self._read_tuple(data, relation, key_columns)
            if kind == b"U":
                marker = data.take(1)
        if kind == b"D" and old_key is not None:
            after = {}
        elif kind != b"D" and marker == b"N":
            after = self._read_tuple(data, relation, self._projected | key_columns)
        else:
            raise CDCDecodeError(f"Unexpected pgoutput tuple marker {marker!r} for {kind!r}")
        key = {}
        source = old_key if old_key is not None else after
        for name in key_columns:
            value = source.get(name, UNAVAILABLE)
            if value is not UNAVAILABLE:
                key[name] = value
        values = {name: after.get(name, UNAVAILABLE) for name in self.projection} if kind != b"D" else {}
        return Change(_OPERATIONS[kind], relation, key if key and key.keys() == key_columns else None, values)

    @staticmethod
    def _read_tuple(data: _Payload, relation: Relation, wanted: set[str] | frozenset[str]) -> dict[str, Value]:
        if data.number("H") != len(relation.columns):
            raise CDCDecodeError("pgoutput tuple width differs from relation metadata")
        values: dict[str, Value] = {}
        for column in relation.columns:
            kind = data.take(1)
            selected = column.name in wanted
            if kind in (b"n", b"u"):
                if selected:
                    values[column.name] = None if kind == b"n" else UNAVAILABLE
            elif kind in (b"t", b"b"):
                raw = data.take(data.number("I"), skip=not selected)
                if selected:
                    if kind == b"b":
                        raise CDCDecodeError(f"Unsupported binary value for column {column.name!r}")
                    values[column.name] = _decode_scalar(column, raw)
            else:
                raise CDCDecodeError(f"Unknown pgoutput value kind {kind!r}")
        return values


def _decode_scalar(column: Column, raw: bytes) -> Scalar:
    oid = column.type_oid
    try:
        text = raw.decode("utf-8")
        if oid == 16:
            if text not in ("t", "f"):
                raise ValueError
            return text == "t"
        if oid in _INT_OIDS:
            value = int(text)
            limit = 1 << (_INT_OIDS[oid] - 1)
            if not -limit <= value < limit:
                raise ValueError
            return value
        if oid in _FLOAT_OIDS:
            value = float(text)
            if not isfinite(value) and text not in ("NaN", "Infinity", "-Infinity"):
                raise ValueError
            return value
        return text
    except ValueError as error:
        raise CDCDecodeError(f"Invalid scalar value for column {column.name!r} (OID {oid})") from error


def _start_replication(dsn: str, slot: str, publication: str) -> PGconn:
    try:
        from psycopg import pq
        from psycopg.conninfo import make_conninfo
    except ImportError as error:
        raise ImportError("PostgreSQL CDC requires the optional extra: pip install 'vowl[postgres-cdc]'") from error

    conninfo = make_conninfo(dsn, replication="database", client_encoding="UTF8")
    connection = pq.PGconn.connect(conninfo.encode("utf-8"))
    try:
        if connection.status != pq.ConnStatus.OK:
            raise ConnectionError(f"Could not connect to PostgreSQL for CDC: {connection.get_error_message()}")
        escaping = pq.Escaping(connection)
        slot_identifier = escaping.escape_identifier(slot.encode("utf-8"))
        # publication_names is itself parsed as an identifier list by pgoutput.
        publication_literal = escaping.escape_literal(escaping.escape_identifier(publication.encode("utf-8")))
        result = connection.exec_(
            b"START_REPLICATION SLOT %s LOGICAL 0/0 (proto_version '1', publication_names %s)"
            % (slot_identifier, publication_literal)
        )
        try:
            if result.status != pq.ExecStatus.COPY_BOTH:
                raise ConnectionError(f"Could not start PostgreSQL CDC: {result.get_error_message()}")
        finally:
            result.clear()
        connection.nonblocking = 1
    except BaseException:
        connection.finish()
        raise
    return connection


class PostgresCDCReader:
    """Read a dedicated pgoutput slot, starting at its confirmed flush position.

    Open via a context manager. The byte limit includes wire data for unprojected
    columns; it is not a precise bound on Python or libpq memory use.
    """

    def __init__(
        self,
        dsn: str,
        *,
        slot: str,
        publication: str,
        schema: str,
        table: str,
        projection: Sequence[str],
        max_buffer_bytes: int = 16 * 1024 * 1024,
    ) -> None:
        if any(not name or "\0" in name for name in (slot, publication, schema, table)):
            raise ValueError("slot, publication, schema and table must be nonempty and NUL-free")
        if max_buffer_bytes <= 0:
            raise ValueError("max_buffer_bytes must be positive")
        if isinstance(projection, str):
            raise TypeError("projection must be a sequence of column names, not a string")
        self._dsn, self._slot, self._publication = dsn, slot, publication
        self._schema, self._table = schema, table
        self._projection = tuple(projection)
        self._max_buffer_bytes = max_buffer_bytes
        self._connection: PGconn | None = None
        self._decoder: _PgoutputDecoder | None = None
        self._outstanding: CommittedBatch | None = None
        self._flushed_lsn = 0
        self._next_feedback = 0.0

    def __enter__(self) -> Self:
        if self._connection is not None:
            raise RuntimeError("PostgreSQL CDC reader is already open")
        decoder = _PgoutputDecoder(self._schema, self._table, self._projection, self._max_buffer_bytes)
        self._connection = _start_replication(self._dsn, self._slot, self._publication)
        self._decoder = decoder
        self._flushed_lsn = 0
        self._next_feedback = monotonic() + _FEEDBACK_INTERVAL
        return self

    def __exit__(
        self, exc_type: type[BaseException] | None, exc_value: BaseException | None, traceback: TracebackType | None
    ) -> None:
        self.close()

    def close(self) -> None:
        connection, self._connection = self._connection, None
        self._decoder = None
        self._outstanding = None
        if connection is not None:
            connection.finish()

    def read_batch(self, timeout: float) -> CommittedBatch | None:
        """Read one committed transaction; a timeout preserves a partially read one."""
        if not isfinite(timeout) or timeout < 0:
            raise ValueError("timeout must be finite and nonnegative")
        connection, decoder = self._connection, self._decoder
        if connection is None or decoder is None:
            raise RuntimeError("PostgreSQL CDC reader is not open")
        if self._outstanding is not None:
            raise RuntimeError("Acknowledge the outstanding PostgreSQL CDC batch before reading another")
        deadline = monotonic() + timeout
        try:
            # libpq may already have COPY frames buffered, so try it before selecting on the socket.
            connection.consume_input()
            while True:
                now = monotonic()
                if now >= self._next_feedback:
                    self._feedback(connection, self._flushed_lsn)
                size, frame = connection.get_copy_data(1)
                if size < 0:
                    raise ConnectionError("PostgreSQL closed the CDC replication stream")
                if size > 0:
                    if frame[0] == ord("w") and size > 25:
                        if (batch := decoder.feed(bytes(frame[25:]))) is not None:
                            self._outstanding = batch
                            return batch
                    elif frame[0] == ord("k") and size == 18 and frame[17] in (0, 1):
                        if frame[17]:
                            # Never use walEnd from a primary keepalive as any feedback LSN.
                            self._feedback(connection, self._flushed_lsn)
                    else:
                        raise CDCDecodeError("Invalid PostgreSQL replication COPY frame")
                now = monotonic()
                if now >= deadline:
                    return None
                if size == 0:
                    ready, _, _ = select(
                        [connection.socket], [], [], max(0.0, min(deadline, self._next_feedback) - now)
                    )
                    if ready:
                        connection.consume_input()
        except BaseException:
            self.close()
            raise

    def acknowledge(self, batch: CommittedBatch) -> None:
        connection = self._connection
        if connection is None or self._outstanding is not batch:
            raise ValueError("Can only acknowledge the outstanding batch from this PostgreSQL CDC reader")
        try:
            self._feedback(connection, batch.end_lsn)
        except BaseException:
            self.close()
            raise
        self._flushed_lsn = batch.end_lsn
        self._outstanding = None

    def _feedback(self, connection: PGconn, flush_lsn: int) -> None:
        timestamp = time_ns() // 1000 - _PG_EPOCH_MICROSECONDS
        packet = pack("!cQQQqB", b"r", flush_lsn, flush_lsn, 0, timestamp, 0)
        if connection.put_copy_data(packet) != 1 or connection.flush() != 0:
            raise ConnectionError("Could not send PostgreSQL CDC feedback; reconnect to replay as needed")
        self._next_feedback = monotonic() + _FEEDBACK_INTERVAL
