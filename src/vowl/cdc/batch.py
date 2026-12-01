"""Run one finite CDC validation batch without changing the core validation API."""

from __future__ import annotations

import hashlib
import json
import os
from collections.abc import Sequence
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa

from ..config import ValidationConfig
from ..contracts.contract import Contract
from ..validate import validate_data
from ..validation.runner import _changed_row_deferral
from .base import CDCReader
from .models import UNAVAILABLE, Change, Scalar

_PG_ARROW_TYPES = {
    16: pa.bool_(),
    20: pa.int64(),
    21: pa.int16(),
    23: pa.int32(),
    25: pa.string(),
    700: pa.float32(),
    701: pa.float64(),
    1042: pa.string(),
    1043: pa.string(),
    2950: pa.string(),
}


def _to_arrow(changes: Sequence[Change]) -> pa.Table:
    first = changes[0]
    types = {column.name: column.type_oid for column in first.relation.columns}
    values: dict[str, list[Scalar]] = {name: [] for name in first.values}
    for change in changes:
        if (change.relation.schema, change.relation.table) != (first.relation.schema, first.relation.table):
            raise ValueError("CDC validation accepts one source table per batch")
        current_types = {column.name: column.type_oid for column in change.relation.columns}
        if change.values.keys() != values.keys() or any(types.get(name) != current_types.get(name) for name in values):
            raise ValueError("CDC projection or column types changed within the batch")
        for name, column_values in values.items():
            value = change.values[name]
            if value is UNAVAILABLE:
                raise ValueError(f"CDC after-image does not contain projected column {name!r}")
            column_values.append(value)

    if not values:
        raise ValueError("CDC validation requires at least one projected column")
    arrays = {}
    for name, column_values in values.items():
        arrow_type = _PG_ARROW_TYPES.get(types.get(name, 0))
        if arrow_type is None:
            raise ValueError(f"Unsupported PostgreSQL type for projected column {name!r}")
        arrays[name] = pa.array(column_values, type=arrow_type)
    return pa.table(arrays)


def validate_next_batch(
    reader: CDCReader,
    contract: Contract | str | Path,
    *,
    source_id: str,
    output_dir: str | Path,
    timeout: float = 5.0,
) -> Path | None:
    """Validate at most one transaction and return its published report path.

    ``source_id`` must identify this database and slot generation uniquely and
    stay unchanged across retries. Use a new ID when recreating the slot.
    The caller owns the reader and must reconnect after a batch failure.
    """
    if not source_id.strip():
        raise ValueError("source_id must identify the database and slot generation")
    resolved = contract if isinstance(contract, Contract) else Contract.load(str(contract))
    if len(resolved.get_schema_names()) != 1:
        raise ValueError("CDC pilot requires a contract with exactly one schema")

    batch = reader.read_batch(timeout)
    if batch is None:
        return None

    source_hash = hashlib.sha256(source_id.encode()).hexdigest()
    directory = Path(output_dir).resolve()
    report = directory / f"{source_hash}-{batch.end_lsn:016x}"
    if report.exists():
        if not all(
            (report / name).is_file() for name in ("vowl_results_summary.json", "vowl_results_check_results.csv")
        ):
            raise RuntimeError(f"Incomplete CDC report: {report}")
    else:
        changes = [change for change in batch.changes if change.operation in ("insert", "update")]
        position = {
            "xid": batch.xid,
            "commit_lsn": f"{batch.commit_lsn:X}",
            "end_lsn": f"{batch.end_lsn:X}",
            "row_images": len(changes),
            "deletes": sum(change.operation == "delete" for change in batch.changes),
        }
        result = None
        if changes:
            df = _to_arrow(changes)
            required_columns = {
                column
                for refs in resolved.get_check_references_by_schema().values()
                for ref in refs
                if _changed_row_deferral(ref) is None and (column := ref.get_column_name()) is not None
            }
            if missing := required_columns.difference(df.column_names):
                raise ValueError(
                    f"CDC projection is missing columns needed by row checks: {', '.join(sorted(missing))}"
                )
            result = validate_data(resolved, df=df, config=ValidationConfig(check_scope="changed_rows"))
            status = result.summary["validation_summary"]
            connection_error = any(
                outcome != "success" for checks in status["connection_results"].values() for outcome in checks.values()
            )
            if status["errors"] or connection_error:
                details = [check.details for check in result.check_results if check.status == "ERROR"]
                if connection_error:
                    details.append(str(status["connection_results"]))
                raise RuntimeError(f"CDC validation could not execute: {'; '.join(details)}")
            result.summary["cdc"] = position

        directory.mkdir(parents=True, exist_ok=True)
        with TemporaryDirectory(dir=directory, prefix=".cdc-") as temp:
            staged = Path(temp) / "report"
            staged.mkdir()
            if result is not None:
                result.save(str(staged), outputs=[])
            else:
                deferred = [
                    {
                        "schema": schema,
                        "check_path": ref.path,
                        "reason": _changed_row_deferral(ref) or "No insert or update row images",
                    }
                    for schema, refs in resolved.get_check_references_by_schema().items()
                    for ref in refs
                ]
                summary = {
                    "validation_summary": {
                        "check_scope": "changed_rows",
                        "outcome": "no_row_images",
                        "evaluated_checks": 0,
                        "not_evaluated_checks": deferred,
                        "success_rate": None,
                    },
                    "check_results": [],
                    "contract_metadata": resolved.get_metadata(),
                    "cdc": position,
                }
                (staged / "vowl_results_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
                (staged / "vowl_results_check_results.csv").write_text("check_name,status\n", encoding="utf-8")
            for path in staged.iterdir():
                with path.open("r+b") as file:
                    os.fsync(file.fileno())
            staged.rename(report)

    reader.acknowledge(batch)
    return report
