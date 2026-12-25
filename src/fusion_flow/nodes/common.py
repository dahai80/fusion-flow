import logging

from ..errors import PermanentError, TransientError

logger = logging.getLogger("fusion_flow")

EVIDENCE_EVENT = "evidence"


def record_evidence(event_bus, node: str, job_id: str, data: dict) -> None:
    # Every factory-loop node records exactly one evidence event per run so an
    # operator can reconstruct what the loop did from the event stream alone.
    event_bus.emit(EVIDENCE_EVENT, job_id=job_id, data={"node": node, **data})


def fail_visible(node: str, reason: str) -> PermanentError:
    # Blocked/paused paths must FAIL VISIBLY: the job lands in a terminal
    # failed state with the reason on the job row, never retried into
    # silence, never auto-resumed by the library.
    return PermanentError(f"{node} blocked: {reason}")


def retry_later(node: str, reason: str) -> TransientError:
    # Pending/waiting states keep the job queued through backoff instead of
    # failing it — the gate is expected to resolve without operator action.
    return TransientError(f"{node} waiting: {reason}")
