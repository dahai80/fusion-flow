import logging

from ..errors import PermanentError
from ..models import JobSpec
from .admit import DEFAULT_REJECT_KIND, AdmitNode
from .evidence import EvidenceImportNode
from .gate import G1GateNode

logger = logging.getLogger("fusion_flow")

DEFAULT_PULL_KIND = "scout_pull"
DEFAULT_DISPATCH_KIND = "cowork_dispatch"


def attach_scout_loop(
    flow,
    *,
    source,
    guard,
    gates,
    evidence,
    pull_kind: str = DEFAULT_PULL_KIND,
    reject_kind: str = DEFAULT_REJECT_KIND,
    dispatch_kind: str = DEFAULT_DISPATCH_KIND,
    max_materials: int = 100,
) -> dict:
    # Scout loop template: channel source pull -> guard admit -> cowork
    # dispatch -> G1 gate -> evidence import. All service clients are
    # INJECTED (source/guard/gates/evidence); the library ships mocks for
    # tests and never HTTP clients.
    #   source.pull() -> list[dict] of raw materials (channel adapter)
    #   guard.admit_material(material) -> dict  (fusion-guard /v1/admit/material)
    #   gates.create/query/decide(...)          (fusion-harness gates, CAS)
    #   evidence.import_evidence(evidence)      (fusion-evidence)
    # Every node records an evidence event; blocked/paused paths fail
    # visibly (PermanentError) and the admit reject branch enqueues a
    # reject-kind job. Returns the node instances for further wiring.
    admit_node = AdmitNode(flow, guard, reject_kind=reject_kind, next_kind=dispatch_kind)
    gate_node = G1GateNode(flow, gates, next_kind="evidence_import")
    evidence_node = EvidenceImportNode(flow, evidence)

    flow.handler(pull_kind)(make_pull_handler(flow, source, max_materials))
    flow.handler(dispatch_kind)(
        make_dispatch_handler(next_kind="g1_gate", gate_default={"name": "g1"})(flow)
    )
    admit_node.register()
    gate_node.register()
    evidence_node.register()
    logger.info(
        "scout loop attached kinds=%s,%s,admit,g1_gate,evidence_import", pull_kind, dispatch_kind
    )
    return {
        "admit": admit_node,
        "g1_gate": gate_node,
        "evidence_import": evidence_node,
    }


def make_pull_handler(flow, source, max_materials: int):
    async def scout_pull(ctx, payload) -> str:
        materials = await source.pull()
        if not isinstance(materials, list):
            raise PermanentError("scout_pull source returned non-list")
        count = 0
        for material in materials[:max_materials]:
            flow.enqueue(JobSpec(kind="admit", payload={"material": material}))
            count += 1
        flow.event_bus.emit(
            "evidence", job_id=ctx.job.id, data={"node": "scout_pull", "pulled": count}
        )
        return f"ref://pulled/{count}"

    return scout_pull


def make_dispatch_handler(*, next_kind: str, gate_default: dict):
    # Cowork dispatch marks the handoff point in the event stream: cowork owns
    # DAG execution, the template chains gate -> evidence import from here
    # with the gate spec carried on the dispatch payload (or a default).

    def build(flow):
        async def cowork_dispatch(ctx, payload) -> str:
            gate_spec = payload.get("gate")
            if gate_spec is None:
                gate_spec = {**gate_default, "material": payload.get("material")}
            flow.enqueue(
                JobSpec(
                    kind=next_kind,
                    payload={"gate": gate_spec, "material": payload.get("material")},
                )
            )
            return f"ref://dispatch/{ctx.job.id}"

        return cowork_dispatch

    return build


__all__ = ["attach_scout_loop", "DEFAULT_PULL_KIND", "DEFAULT_DISPATCH_KIND"]
