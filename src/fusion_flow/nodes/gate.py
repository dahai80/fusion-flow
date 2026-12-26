import logging

from ..errors import PermanentError
from ..models import JobSpec
from .common import fail_visible, record_evidence, retry_later

logger = logging.getLogger("fusion_flow")

# SOURCE OF TRUTH: gate states and decide() verbs are owned by fusion-harness's
# documented gates API (gates.create/query/decide, CAS via revision). The
# strings below mirror that contract; fusion-ai consumers must not invent new
# states here — changes go through fusion-harness first, then this file.
GATE_STATES = ("pending", "paused", "approved", "rejected")


class G1GateNode:
    # Calls fusion-harness gates.create/query/decide through an INJECTED
    # adapter. Adapter contract:
    #   create(gate: dict) -> dict with "gate_id" and "revision"
    #   query(gate_id: str) -> dict with "state" and "revision"
    #     state: "pending" | "paused" | "approved" | "rejected"
    #   decide(gate_id: str, decision: str, expect_revision: int) -> dict
    # CAS: decide() carries the revision observed by query(); a stale
    # revision raises -> surfaced as a normal failure, retried by the
    # backoff path.
    # pending -> TransientError (backoff re-check, no operator action);
    # paused -> evidence event + visible fail (cowork interrupt/resolve
    # maps the resume; the library never auto-resumes).

    def __init__(self, flow, gates, *, next_kind: str | None = None):
        self.flow = flow
        self.gates = gates
        self.next_kind = next_kind

    def register(self) -> None:
        # Bind __call__ explicitly: inspect.iscoroutinefunction is False for
        # an instance with an async __call__, and the pool would dispatch the
        # node as a sync handler.
        self.flow.handler("g1_gate")(self.__call__)

    async def __call__(self, ctx, payload) -> str:
        if self.gates is None:
            raise PermanentError("g1_gate node has no gates adapter configured")
        gate_spec = payload.get("gate")
        if not isinstance(gate_spec, dict):
            raise PermanentError("g1_gate payload missing 'gate' object")
        gate_id = payload.get("gate_id") or (await self.gates.create(gate_spec)).get("gate_id")
        if not gate_id:
            raise PermanentError("g1_gate adapter returned no gate_id")
        state_info = await self.gates.query(gate_id)
        state = state_info.get("state")
        record_evidence(
            self.flow.event_bus, "g1_gate", ctx.job.id, {"gate_id": gate_id, "state": state}
        )
        if state == "pending":
            raise retry_later("g1_gate", f"gate {gate_id} pending")
        if state == "paused":
            raise fail_visible("g1_gate", f"gate {gate_id} paused; operator resume required")
        if state not in ("approved", "rejected"):
            raise fail_visible(
                "g1_gate", f"gate {gate_id} unknown state {state!r} (known: {GATE_STATES})"
            )
        revision = state_info.get("revision")
        await self.gates.decide(gate_id, state, expect_revision=revision)
        if state == "rejected":
            raise fail_visible("g1_gate", f"gate {gate_id} rejected by reviewer")
        if self.next_kind:
            evidence_payload = payload.get("evidence") or {
                "gate_id": gate_id,
                "material": payload.get("material"),
            }
            self.flow.enqueue(JobSpec(kind=self.next_kind, payload={"evidence": evidence_payload}))
        return f"ref://gate/{gate_id}"


__all__ = ["G1GateNode"]
