import logging

from ..errors import PermanentError
from ..models import JobSpec
from .common import fail_visible, record_evidence

logger = logging.getLogger("fusion_flow")

# SOURCE OF TRUTH: admit decisions ("admitted" | "blocked" + "blocked_scope")
# are owned by fusion-guard's documented POST /v1/admit/material contract.
# The strings below mirror that contract; changes go through fusion-guard
# first, then this file.
ADMIT_DECISIONS = ("admitted", "blocked")

DEFAULT_REJECT_KIND = "scout_reject"


class AdmitNode:
    # Calls fusion-guard POST /v1/admit/material through an INJECTED adapter
    # (the library ships no HTTP client — same pattern as DriveConnector's
    # transport). Adapter contract:
    #   admit_material(material: dict) -> dict with keys:
    #     decision: "admitted" | "blocked"
    #     blocked_scope: str (required when blocked)
    #     admit_id: str (optional)
    # blocked_scope routes to a reject-branch job AND fails the admit job
    # visibly; neither path is retried.

    def __init__(
        self,
        flow,
        guard,
        *,
        reject_kind: str = DEFAULT_REJECT_KIND,
        next_kind: str | None = None,
    ):
        self.flow = flow
        self.guard = guard
        self.reject_kind = reject_kind
        self.next_kind = next_kind

    def register(self) -> None:
        # Bind __call__ explicitly: inspect.iscoroutinefunction is False for
        # an instance with an async __call__, and the pool would dispatch the
        # node as a sync handler.
        self.flow.handler("admit")(self.__call__)

    async def __call__(self, ctx, payload) -> str:
        if self.guard is None:
            raise PermanentError("admit node has no guard adapter configured")
        material = payload.get("material")
        if not isinstance(material, dict):
            raise PermanentError("admit payload missing 'material' object")
        result = await self.guard.admit_material(material)
        decision = result.get("decision")
        record_evidence(
            self.flow.event_bus, "admit", ctx.job.id, {"decision": decision, **_subset(result)}
        )
        if decision == "blocked":
            scope = result.get("blocked_scope", "unknown")
            # Reject branch: enqueue the configured reject kind so downstream
            # consumers see the rejection, then fail this job visibly.
            self.flow.enqueue(
                JobSpec(
                    kind=self.reject_kind,
                    payload={"reason": "blocked_scope", "scope": scope, "material": material},
                )
            )
            raise fail_visible("admit", f"scope={scope}")
        if decision != "admitted":
            raise fail_visible("admit", f"unknown decision {decision!r} (known: {ADMIT_DECISIONS})")
        admit_id = result.get("admit_id", ctx.job.id)
        if self.next_kind:
            self.flow.enqueue(
                JobSpec(
                    kind=self.next_kind,
                    payload={"material": material, "admit_id": admit_id},
                )
            )
        return f"ref://admit/{admit_id}"


def _subset(result: dict) -> dict:
    return {k: v for k, v in result.items() if k in ("blocked_scope", "admit_id")}


__all__ = ["AdmitNode", "DEFAULT_REJECT_KIND"]
