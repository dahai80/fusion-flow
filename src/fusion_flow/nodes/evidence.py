import logging

from ..errors import PermanentError
from .common import fail_visible, record_evidence

logger = logging.getLogger("fusion_flow")

# SOURCE OF TRUTH: import statuses ("imported" | "paused") are owned by
# fusion-evidence's documented import contract. The strings below mirror
# that contract; changes go through fusion-evidence first, then this file.
EVIDENCE_STATUSES = ("imported", "paused")


class EvidenceImportNode:
    # Calls fusion-evidence import through an INJECTED adapter. Adapter
    # contract:
    #   import_evidence(evidence: dict) -> dict with "status":
    #     "imported" | "paused"
    # A paused import surfaces to the operator as a visible failure and is
    # NEVER auto-resolved or re-enqueued by the library — resuming is an
    # operator decision (retry/replay the job after the service resumes).

    def __init__(self, flow, evidence):
        self.flow = flow
        self.evidence = evidence

    def register(self) -> None:
        # Bind __call__ explicitly: inspect.iscoroutinefunction is False for
        # an instance with an async __call__, and the pool would dispatch the
        # node as a sync handler.
        self.flow.handler("evidence_import")(self.__call__)

    async def __call__(self, ctx, payload) -> str:
        if self.evidence is None:
            raise PermanentError("evidence_import node has no evidence adapter configured")
        evidence = payload.get("evidence")
        if not isinstance(evidence, dict):
            raise PermanentError("evidence_import payload missing 'evidence' object")
        result = await self.evidence.import_evidence(evidence)
        status = result.get("status")
        record_evidence(self.flow.event_bus, "evidence_import", ctx.job.id, {"status": status})
        if status == "paused":
            raise fail_visible("evidence_import", "service paused; operator resume required")
        if status != "imported":
            raise fail_visible(
                "evidence_import", f"unknown status {status!r} (known: {EVIDENCE_STATUSES})"
            )
        return f"ref://evidence/{result.get('import_id', ctx.job.id)}"


__all__ = ["EvidenceImportNode"]
