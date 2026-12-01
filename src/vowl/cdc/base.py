"""Bounded read and explicit acknowledgement for committed changes."""

from typing import Protocol

from vowl.cdc.models import CommittedBatch


class CDCReader(Protocol):
    def read_batch(self, timeout: float) -> CommittedBatch | None:
        """Return one committed batch or None after waiting at most timeout seconds."""
        ...

    def acknowledge(self, batch: CommittedBatch) -> None:
        """Acknowledge the outstanding batch after its result has been persisted."""
        ...

    def close(self) -> None:
        """Close the reader without acknowledging pending changes."""
        ...
