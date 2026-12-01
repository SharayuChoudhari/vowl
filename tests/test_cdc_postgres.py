"""Focused pgoutput decoder and replication feedback tests without a database."""

from collections import deque
from dataclasses import replace
from struct import pack, unpack

import pytest

from vowl.cdc import UNAVAILABLE, CDCDecodeError, PostgresCDCReader
from vowl.cdc import postgres as cdc


def begin(xid=42, lsn=100):
    return b"B" + pack("!QqI", lsn, 0, xid)


def commit(lsn=100, end=122):
    return b"C" + pack("!BQQq", 0, lsn, end, 0)


def relation(*columns):
    return (
        b"R"
        + pack("!I", 9)
        + b"public\0embeddings\0d"
        + pack("!H", len(columns))
        + b"".join(pack("!B", key) + name.encode() + b"\0" + pack("!Ii", oid, -1) for name, oid, key in columns)
    )


def tup(*cells):
    return pack("!H", len(cells)) + b"".join(cells)


def text(data):
    return b"t" + pack("!I", len(data)) + data


def row(kind, *parts):
    return kind + pack("!I", 9) + b"".join(parts)


def decoder(projection, max_bytes=4096):
    return cdc._PgoutputDecoder("public", "embeddings", projection, max_bytes)


def test_decodes_committed_scalar_rows_in_event_order_without_reading_vector_bytes():
    decode = decoder(["id", "active", "score", "label", "missing"])
    columns = [("id", 23, True), ("active", 16, False), ("score", 701, False), ("label", 1043, False)]
    vector = text(b"\xff unreadable as UTF-8")
    first = tup(text(b"1"), text(b"t"), text(b"1.25"), b"n", vector)
    old = tup(text(b"1"), b"n", b"n", b"n", b"n")
    updated = tup(text(b"2"), text(b"f"), text(b"-2.5"), b"u", vector)

    for payload in (
        begin(),
        b"Y" + pack("!I", 40001) + b"public\0vector\0",
        relation(*columns, ("vector", 40001, False)),
        row(b"I", b"N", first),
        row(b"U", b"K", old, b"N", updated),
        row(b"D", b"K", tup(text(b"2"), b"n", b"n", b"n", b"n")),
    ):
        assert decode.feed(payload) is None

    batch = decode.feed(commit())
    assert batch is not None
    assert (batch.xid, batch.commit_lsn, batch.end_lsn) == (42, 100, 122)
    insert, update, delete = batch.changes
    assert [change.operation for change in batch.changes] == ["insert", "update", "delete"]
    assert insert.key == update.key == {"id": 1}
    assert insert.values == {"id": 1, "active": True, "score": 1.25, "label": None, "missing": UNAVAILABLE}
    assert update.values == {"id": 2, "active": False, "score": -2.5, "label": UNAVAILABLE, "missing": UNAVAILABLE}
    assert delete.key == {"id": 2}
    assert delete.values == {}
    assert insert.relation.columns[0].is_key
    assert insert.relation.columns[-1].type_oid == 40001


def test_update_without_old_tuple_uses_new_key_even_when_not_projected():
    decode = decoder(["label"])
    decode.feed(begin())
    decode.feed(relation(("id", 20, True), ("label", 25, False)))
    decode.feed(row(b"U", b"N", tup(text(b"4294967296"), text("caf\u00e9".encode()))))
    batch = decode.feed(commit())
    assert batch is not None
    assert batch.changes[0].key == {"id": 4294967296}
    assert batch.changes[0].values == {"label": "caf\u00e9"}


@pytest.mark.parametrize(
    ("message", "error"),
    [
        (relation(("id", 40001, True)), "Unsupported projected column"),
        (row(b"I", b"N", tup(text(b"2147483648"))), "Invalid scalar value"),
        (row(b"I", b"N", tup(b"b" + pack("!I", 1) + b"0")), "Unsupported binary value"),
        (row(b"I", b"N", tup(text(b"1")))[:-1], "Truncated"),
        (row(b"I", b"N", tup()), "tuple width"),
        (row(b"I", b"N", tup(text(b"1"))) + b"\0", "trailing bytes"),
        (b"T", "Unsupported pgoutput message"),
        (commit(lsn=110), "Invalid pgoutput transaction LSNs"),
    ],
)
def test_rejects_unsupported_or_malformed_payloads(message, error):
    decode = decoder(["id"])
    decode.feed(begin())
    decode.feed(relation(("id", 23, True)))
    with pytest.raises(CDCDecodeError, match=error):
        decode.feed(message)


def xlog(payload):
    return b"w" + pack("!QQq", 100, 9000, 0) + payload


def keepalive():
    return b"k" + pack("!QqB", 9000, 0, 1)


class FakeConnection:
    socket = 5

    def __init__(self, *frames):
        self.frames = deque(frames)
        self.feedback = []
        self.closed = False
        self.flush_result = 0

    def consume_input(self):
        pass

    def get_copy_data(self, async_):
        assert async_ == 1
        frame = self.frames.popleft() if self.frames else b""
        return len(frame), memoryview(frame)

    def put_copy_data(self, data):
        kind, write, flush, apply, _, reply = unpack("!cQQQqB", data)
        assert (kind, apply, reply) == (b"r", 0, 0)
        self.feedback.append((write, flush))
        return 1

    def flush(self):
        return self.flush_result

    def finish(self):
        self.closed = True


def reader(monkeypatch, connection, **options):
    monkeypatch.setattr(cdc, "_start_replication", lambda *_: connection)
    return PostgresCDCReader(
        "db", slot="pilot", publication="pilot", schema="public", table="embeddings", projection=["id"], **options
    )


def test_timeout_preserves_transaction_and_keepalives_never_advance_lsn(monkeypatch):
    connection = FakeConnection(keepalive(), xlog(begin()))
    with reader(monkeypatch, connection) as source:
        assert source.read_batch(0) is None  # initial keepalive
        assert source.read_batch(0) is None  # BEGIN, but no COMMIT yet
        assert connection.feedback == [(0, 0)]
        connection.frames.extend(
            [xlog(relation(("id", 23, True))), xlog(row(b"I", b"N", tup(text(b"3")))), xlog(commit())]
        )
        batch = source.read_batch(1)
        assert batch is not None
        assert batch.changes[0].values == {"id": 3}
        assert connection.feedback == [(0, 0)]
        with pytest.raises(RuntimeError, match="outstanding"):
            source.read_batch(1)
        with pytest.raises(ValueError, match="outstanding"):
            source.acknowledge(replace(batch))
        assert connection.feedback == [(0, 0)]
        source.acknowledge(batch)
        connection.frames.append(keepalive())
        assert source.read_batch(0) is None
        assert connection.feedback == [(0, 0), (122, 122), (122, 122)]
        with pytest.raises(ValueError, match="outstanding"):
            source.acknowledge(batch)
    assert connection.closed


def test_idle_read_waits_only_until_deadline_and_sends_periodic_unadvanced_feedback(monkeypatch):
    elapsed = 0.0
    waits = []

    def wait(readable, writable, errors, timeout):
        nonlocal elapsed
        assert readable == [FakeConnection.socket] and not writable and not errors
        elapsed += timeout
        waits.append(timeout)
        return [], [], []

    monkeypatch.setattr(cdc, "monotonic", lambda: elapsed)
    monkeypatch.setattr(cdc, "select", wait)
    connection = FakeConnection()
    with reader(monkeypatch, connection) as source:
        assert source.read_batch(12.0) is None
    assert waits == [10.0, 2.0]
    assert connection.feedback == [(0, 0)]


def test_decode_overflow_closes_without_acknowledgement(monkeypatch):
    metadata = relation(("id", 23, True), ("vector", 40001, False))
    changes = row(b"I", b"N", tup(text(b"3"), text(b"[1,2,3]")))
    connection = FakeConnection(xlog(begin()), xlog(metadata), xlog(changes), xlog(changes), xlog(commit()))
    byte_limit = len(begin()) + len(metadata) + len(changes)
    with reader(monkeypatch, connection, max_buffer_bytes=byte_limit) as source:
        with pytest.raises(CDCDecodeError, match="buffer limit"):
            source.read_batch(1)
        assert connection.closed
        assert connection.feedback == []
        with pytest.raises(RuntimeError, match="not open"):
            source.read_batch(1)


def test_closing_unacknowledged_reader_does_not_send_feedback(monkeypatch):
    connection = FakeConnection(xlog(begin()), xlog(commit()))
    with reader(monkeypatch, connection) as source:
        assert source.read_batch(1) is not None
    assert connection.closed
    assert connection.feedback == []


def test_failed_feedback_invalidates_reader(monkeypatch):
    connection = FakeConnection(xlog(begin()), xlog(commit()))
    connection.flush_result = 1
    with reader(monkeypatch, connection) as source:
        batch = source.read_batch(1)
        assert batch is not None
        with pytest.raises(ConnectionError, match="reconnect to replay"):
            source.acknowledge(batch)
        assert connection.closed
        with pytest.raises(ValueError, match="outstanding"):
            source.acknowledge(batch)
