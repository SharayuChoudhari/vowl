from __future__ import annotations

import json
import os
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from types import SimpleNamespace

import pyarrow as pa
import pytest

from vowl import Contract, ValidationConfig, ValidationResult
from vowl.cdc import Change, CommittedBatch
from vowl.cdc.batch import validate_next_batch
from vowl.cdc.models import UNAVAILABLE, Column, Relation
from vowl.validate import validate_data as run_validation


@pytest.fixture
def contract() -> Contract:
    return Contract(
        {
            "apiVersion": "v3.2.0",
            "kind": "DataContract",
            "version": "1.0.0",
            "id": "cdc-sample",
            "status": "active",
            "schema": [
                {
                    "name": "embeddings",
                    "properties": [
                        {"name": "id", "logicalType": "integer", "primaryKey": True},
                        {"name": "document_id", "logicalType": "string", "required": True, "unique": True},
                        {
                            "name": "state",
                            "logicalType": "string",
                            "enum": [{"value": "ready"}, {"value": "pending"}],
                            "logicalTypeOptions": {"minLength": 4},
                        },
                    ],
                    "quality": [
                        {"name": "aggregate", "type": "library", "metric": "rowCount", "mustBe": 10},
                        {"name": "custom", "type": "sql", "query": "SELECT 0 FROM embeddings LIMIT 1", "mustBe": 0},
                    ],
                }
            ],
        }
    )


@dataclass
class FakeReader:
    batch: CommittedBatch
    on_ack: object = None
    acked: list[CommittedBatch] = field(default_factory=list)

    def read_batch(self, timeout: float) -> CommittedBatch:
        return self.batch

    def acknowledge(self, batch: CommittedBatch) -> None:
        if callable(self.on_ack):
            self.on_ack()
        self.acked.append(batch)


def _transaction(value: object, operation: str = "update") -> CommittedBatch:
    relation = Relation(
        schema="public",
        table="embeddings",
        relation_id=1,
        replica_identity="d",
        columns=(
            Column("id", 23, -1, True),
            Column("document_id", 25, -1, False),
            Column("state", 25, -1, False),
        ),
    )
    changes = (
        Change(
            operation=operation,
            relation=relation,
            key={"id": 1},
            values={
                "id": 1,
                "document_id": value,
                "state": "ready",
            }
            if operation != "delete"
            else {},
        ),
    )
    return CommittedBatch(xid=1, commit_lsn=250, end_lsn=300, changes=changes)


def _summary(path: Path) -> dict:
    return json.loads((path / "vowl_results_summary.json").read_text(encoding="utf-8"))["validation_summary"]


def test_scope_runs_row_rules_but_defers_uncertain_and_table_rules(contract, capsys, tmp_path):
    data = pa.table({"id": [1, 2], "document_id": ["same", "same"], "state": ["ready", "no"]})
    result = run_validation(contract, df=data, config=ValidationConfig(check_scope="changed_rows"))
    result.print_summary().save(str(tmp_path), outputs=[])
    summary = _summary(tmp_path)
    assert summary["check_scope"] == "changed_rows"
    assert summary["evaluated_checks"] == len(result.check_results) > 0
    assert summary["success_rate"] == summary["passed"] / summary["evaluated_checks"] * 100
    assert summary["failed"] == 2  # enum and minimum length, not uniqueness
    deferred = summary["not_evaluated_checks"]
    assert any(item["check_path"].endswith(".unique") for item in deferred)
    assert any(item["check_path"].endswith(".primaryKey") for item in deferred)
    assert len([item for item in deferred if ".quality[" in item["check_path"]]) == 2
    assert not any("unique" in check.check_name for check in result.check_results)
    output = capsys.readouterr().out
    assert "Changed-row validation" in output and "Not evaluated" in output

    full = run_validation(contract, df=data)
    assert "not_evaluated_checks" not in full.summary["validation_summary"]
    assert any("unique" in check.check_name and check.status == "FAILED" for check in full.check_results)


def test_zero_eligible_does_not_claim_success(capsys, tmp_path):
    contract = Contract(
        {
            "apiVersion": "v3.1.0",
            "kind": "DataContract",
            "version": "1.0.0",
            "id": "no-eligible",
            "status": "active",
            "schema": [{"name": "embeddings", "properties": [{"name": "id", "unique": True}]}],
        }
    )
    result = run_validation(contract, df=pa.table({"id": [1]}), config=ValidationConfig(check_scope="changed_rows"))
    assert not result.passed
    result.print_summary().save(str(tmp_path), outputs=[])
    assert "No checks evaluated" in capsys.readouterr().out
    assert _summary(tmp_path)["success_rate"] is None


def test_batches_publish_before_ack_and_reuse_completed_report(contract, tmp_path, monkeypatch):
    def lost_connection():
        (report,) = tmp_path.iterdir()
        assert _summary(report)["failed"] == 1
        raise ConnectionError("lost before acknowledgement")

    transaction = _transaction(None)
    reader = FakeReader(transaction, lost_connection)
    with pytest.raises(ConnectionError):
        validate_next_batch(reader, contract, source_id="test-slot", output_dir=tmp_path)
    assert not reader.acked
    (report,) = tmp_path.iterdir()

    def no_revalidation(*args, **kwargs):
        pytest.fail("already published report was revalidated")

    monkeypatch.setattr("vowl.cdc.batch.validate_data", no_revalidation)
    replay = FakeReader(transaction)
    assert validate_next_batch(replay, contract, source_id="test-slot", output_dir=tmp_path) == report
    assert replay.acked == [transaction]
    assert list(tmp_path.iterdir()) == [report]


def test_report_write_failure_is_not_acknowledged(contract, tmp_path, monkeypatch):
    def fail_save(self, *args, **kwargs):
        raise OSError("disk full")

    monkeypatch.setattr(ValidationResult, "save", fail_save)
    reader = FakeReader(_transaction("doc"))
    with pytest.raises(OSError, match="disk full"):
        validate_next_batch(reader, contract, source_id="test-slot", output_dir=tmp_path)
    assert not reader.acked and not list(tmp_path.iterdir())


def test_execution_error_is_not_acknowledged(contract, tmp_path, monkeypatch):
    failed_execution = SimpleNamespace(
        summary={"validation_summary": {"errors": 1, "connection_results": {}}},
        check_results=[SimpleNamespace(status="ERROR", details="query failed")],
    )
    monkeypatch.setattr("vowl.cdc.batch.validate_data", lambda *args, **kwargs: failed_execution)
    reader = FakeReader(_transaction("doc"))
    with pytest.raises(RuntimeError, match="could not execute"):
        validate_next_batch(reader, contract, source_id="test-slot", output_dir=tmp_path)
    assert not reader.acked and not list(tmp_path.iterdir())


def test_unavailable_value_is_not_treated_as_null(contract, tmp_path):
    reader = FakeReader(_transaction(UNAVAILABLE))
    with pytest.raises(ValueError, match="does not contain projected column 'document_id'"):
        validate_next_batch(reader, contract, source_id="test-slot", output_dir=tmp_path)
    assert not reader.acked and not list(tmp_path.iterdir())


def test_projection_missing_check_column_is_not_acknowledged(contract, tmp_path):
    transaction = _transaction("doc")
    del transaction.changes[0].values["document_id"]
    reader = FakeReader(transaction)
    with pytest.raises(ValueError, match="missing columns needed by row checks: document_id"):
        validate_next_batch(reader, contract, source_id="test-slot", output_dir=tmp_path)
    assert not reader.acked and not list(tmp_path.iterdir())


def test_delete_only_has_coverage_but_no_pass(contract, tmp_path):
    reader = FakeReader(_transaction(None, operation="delete"))
    report = validate_next_batch(reader, contract, source_id="test-slot", output_dir=tmp_path)
    assert report is not None and reader.acked == [reader.batch]
    summary = _summary(report)
    assert summary["outcome"] == "no_row_images"
    assert summary["evaluated_checks"] == 0
    assert summary["success_rate"] is None


@contextmanager
def _postgres_test_dsn(psycopg):
    from test_database_backends import _configure_docker_env, _docker_available, _ibis_backend_available

    if not _ibis_backend_available("postgres"):
        pytest.skip("The Ibis PostgreSQL backend is required")
    if dsn := os.environ.get("VOWL_TEST_POSTGRES_DSN"):
        yield dsn  # Requires an empty, disposable database with logical WAL enabled.
        return

    if not _docker_available():
        pytest.skip("Docker is unavailable and VOWL_TEST_POSTGRES_DSN is unset")
    _configure_docker_env()
    container = pytest.importorskip("testcontainers.postgres")

    with container.PostgresContainer("postgres:16-alpine").with_command("postgres -c wal_level=logical") as pg:
        yield psycopg.conninfo.make_conninfo(
            host=pg.get_container_host_ip(),
            port=pg.get_exposed_port(5432),
            user=pg.username,
            password=pg.password,
            dbname=pg.dbname,
        )


@pytest.mark.docker_integration
def test_postgres_cdc_pilot(contract, tmp_path):
    from vowl.cdc import PostgresCDCReader

    psycopg = pytest.importorskip("psycopg")
    with _postgres_test_dsn(psycopg) as dsn:
        with psycopg.connect(dsn, autocommit=True) as writer:
            writer.execute(
                "CREATE TABLE embeddings (id integer PRIMARY KEY, document_id text, state text, payload bytea)"
            )
            writer.execute("CREATE PUBLICATION vowl_pub FOR TABLE embeddings")
            writer.execute("SELECT * FROM pg_create_logical_replication_slot('vowl_slot', 'pgoutput')")

            def reader():
                return PostgresCDCReader(
                    dsn,
                    slot="vowl_slot",
                    publication="vowl_pub",
                    schema="public",
                    table="embeddings",
                    projection=("id", "document_id", "state"),
                )

            def run(repl):
                return validate_next_batch(repl, contract, source_id="pilot-slot", output_dir=tmp_path)

            with reader() as repl:
                writer.execute("INSERT INTO embeddings VALUES (1, 'doc', 'ready', decode('FF', 'hex'))")
                report = run(repl)
                assert report is not None and _summary(report)["failed"] == 0

                writer.execute("BEGIN")
                writer.execute("UPDATE embeddings SET state = 'rolled back' WHERE id = 1")
                writer.execute("ROLLBACK")
                assert repl.read_batch(0.3) is None

                with writer.transaction():
                    writer.execute("UPDATE embeddings SET document_id = NULL WHERE id = 1")
                    writer.execute("UPDATE embeddings SET document_id = 'doc' WHERE id = 1")
                unacknowledged = repl.read_batch(5)
                assert unacknowledged is not None
                assert [change.values["document_id"] for change in unacknowledged.changes] == [None, "doc"]

            with reader() as repl:
                report = run(repl)
                assert report is not None and report.name.endswith(f"{unacknowledged.end_lsn:016x}")
                summary = _summary(report)
                assert summary["failed"] == 1
                assert any(item["check_path"].endswith(".unique") for item in summary["not_evaluated_checks"])

                writer.execute("DELETE FROM embeddings WHERE id = 1")
                report = run(repl)
                assert report is not None and _summary(report)["outcome"] == "no_row_images"

            import ibis

            options = psycopg.conninfo.conninfo_to_dict(dsn)
            con = ibis.postgres.connect(
                host=options.get("host"),
                port=int(options.get("port", 5432)),
                user=options.get("user"),
                password=options.get("password"),
                database=options["dbname"],
            )
            try:
                writer.execute(
                    "INSERT INTO embeddings (id, document_id, state) VALUES (1, 'duplicate', 'ready'), (2, 'duplicate', 'ready')"
                )
                from vowl import IbisAdapter

                full = run_validation(contract, adapter=IbisAdapter(con))
                assert any("unique" in check.check_name and check.status == "FAILED" for check in full.check_results)
            finally:
                con.disconnect()
