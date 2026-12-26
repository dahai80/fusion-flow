import anyio

from fusion_flow import Flow, JobSpec, attach_scout_loop


class MockGuard:
    # fusion-guard stand-in: admits unless material is in blocked_scopes.

    def __init__(self, blocked_scopes=()):
        self.blocked_scopes = set(blocked_scopes)
        self.calls = []

    async def admit_material(self, material):
        self.calls.append(material)
        if material.get("scope") in self.blocked_scopes:
            return {"decision": "blocked", "blocked_scope": material["scope"]}
        return {"decision": "admitted", "admit_id": f"adm-{len(self.calls)}"}


class MockGates:
    # fusion-harness gates stand-in with revision counters (CAS) and a
    # scriptable state sequence per gate.

    def __init__(self, states=("approved",)):
        self.states = list(states)
        self.created = []
        self.decisions = []

    async def create(self, gate):
        self.created.append(gate)
        return {"gate_id": f"g-{len(self.created)}", "revision": 1}

    async def query(self, gate_id):
        state = self.states.pop(0) if self.states else "approved"
        return {"state": state, "revision": 1}

    async def decide(self, gate_id, decision, expect_revision):
        self.decisions.append((gate_id, decision, expect_revision))
        return {"ok": True}


class MockEvidence:
    # fusion-evidence stand-in: imports unless paused.

    def __init__(self, paused=False):
        self.paused = paused
        self.imported = []

    async def import_evidence(self, evidence):
        if self.paused:
            return {"status": "paused"}
        self.imported.append(evidence)
        return {"status": "imported", "import_id": f"ev-{len(self.imported)}"}


class MockSource:
    def __init__(self, materials):
        self.materials = materials
        self.pulled = 0

    async def pull(self):
        self.pulled += 1
        return self.materials


async def _wait_until(predicate, timeout: float = 5.0, interval: float = 0.01):
    deadline = anyio.current_time() + timeout
    while anyio.current_time() < deadline:
        if predicate():
            return
        await anyio.sleep(interval)
    raise AssertionError("condition not met within timeout")


def _flow(db_path, fake_clock):
    # retry_base_s is cut to milliseconds: gate-pending retries must land
    # inside the test wait window instead of the 30s production backoff.
    return Flow(
        db_path,
        clock=fake_clock,
        retry_base_s=0.01,
        workers=2,
        scheduler_tick_interval=0.05,
        poll_interval=0.01,
        drain_timeout_s=1.0,
    )


async def test_scout_loop_happy_path_end_to_end(db_path, fake_clock):
    flow = _flow(db_path, fake_clock)
    guard = MockGuard()
    gates = MockGates()
    evidence = MockEvidence()
    source = MockSource(
        [
            {"material_id": "m1", "scope": "douyin"},
            {"material_id": "m2", "scope": "douyin"},
        ]
    )
    attach_scout_loop(flow, source=source, guard=guard, gates=gates, evidence=evidence)
    try:
        async with flow.run():
            flow.enqueue(JobSpec(kind="scout_pull", payload={}))
            await _wait_until(lambda: len(evidence.imported) >= 2 and len(gates.decisions) >= 2)
            statuses = {
                j.kind: j.status
                for j in flow.list_jobs(limit=100)
                if j.kind in ("admit", "g1_gate", "evidence_import", "cowork_dispatch")
            }
            assert set(statuses.values()) == {"succeeded"}
            # every node recorded an evidence event
            nodes_seen = {
                e.data.get("node") for e in flow.events(limit=200) if e.event == "evidence"
            }
            assert {"scout_pull", "admit", "g1_gate", "evidence_import"} <= nodes_seen
            # gate decide used CAS revision from query
            assert all(rev == 1 for _, _, rev in gates.decisions)
    finally:
        flow.close()


async def test_admit_blocked_routes_reject_and_fails_visible(db_path, fake_clock):
    flow = _flow(db_path, fake_clock)
    guard = MockGuard(blocked_scopes={"banned"})
    gates = MockGates()
    evidence = MockEvidence()
    source = MockSource([{"material_id": "m1", "scope": "banned"}])
    attach_scout_loop(flow, source=source, guard=guard, gates=gates, evidence=evidence)
    try:
        async with flow.run():
            flow.enqueue(JobSpec(kind="scout_pull", payload={}))
            # reject branch job appears
            await _wait_until(
                lambda: any(j.kind == "scout_reject" for j in flow.list_jobs(limit=50))
            )
            # admit job itself failed visibly
            await _wait_until(
                lambda: any(
                    j.kind == "admit" and j.status == "failed" for j in flow.list_jobs(limit=50)
                )
            )
            admit = next(j for j in flow.list_jobs(kind="admit", limit=10) if j.status == "failed")
            assert "scope=banned" in admit.last_error
            # nothing leaked past admit: no gate or evidence work happened
            assert gates.created == []
            assert evidence.imported == []
            nodes_seen = {
                e.data.get("node") for e in flow.events(limit=200) if e.event == "evidence"
            }
            assert "admit" in nodes_seen
    finally:
        flow.close()


async def test_gate_pending_retries_then_approved(db_path, fake_clock):
    flow = _flow(db_path, fake_clock)
    guard = MockGuard()
    gates = MockGates(states=["pending", "approved"])
    evidence = MockEvidence()
    source = MockSource([{"material_id": "m1", "scope": "douyin"}])
    attach_scout_loop(flow, source=source, guard=guard, gates=gates, evidence=evidence)
    try:
        async with flow.run():
            flow.enqueue(JobSpec(kind="scout_pull", payload={}))
            # ack commits one beat after the handler returns, so wait on the
            # job row, not on the adapter side effect alone.
            await _wait_until(
                lambda: any(
                    j.kind == "g1_gate" and j.status == "succeeded"
                    for j in flow.list_jobs(limit=50)
                )
            )
            # pending attempt consumed a retry, final attempt approved
            assert len(gates.decisions) == 1
            gate_job = next(j for j in flow.list_jobs(kind="g1_gate", limit=10))
            assert gate_job.status == "succeeded"
            assert gate_job.attempts >= 1
    finally:
        flow.close()


async def test_gate_paused_fails_visible_never_auto_resumes(db_path, fake_clock):
    flow = _flow(db_path, fake_clock)
    guard = MockGuard()
    gates = MockGates(states=["paused"])
    evidence = MockEvidence()
    source = MockSource([{"material_id": "m1", "scope": "douyin"}])
    attach_scout_loop(flow, source=source, guard=guard, gates=gates, evidence=evidence)
    try:
        async with flow.run():
            flow.enqueue(JobSpec(kind="scout_pull", payload={}))
            await _wait_until(
                lambda: any(
                    j.kind == "g1_gate" and j.status == "failed" for j in flow.list_jobs(limit=50)
                )
            )
            gate_job = next(
                j for j in flow.list_jobs(kind="g1_gate", limit=10) if j.status == "failed"
            )
            assert "paused" in gate_job.last_error
            assert evidence.imported == []
            nodes_seen = {
                e.data.get("node") for e in flow.events(limit=200) if e.event == "evidence"
            }
            assert {"admit", "g1_gate"} <= nodes_seen
    finally:
        flow.close()


async def test_evidence_paused_fails_visible(db_path, fake_clock):
    flow = _flow(db_path, fake_clock)
    guard = MockGuard()
    gates = MockGates()
    evidence = MockEvidence(paused=True)
    source = MockSource([{"material_id": "m1", "scope": "douyin"}])
    attach_scout_loop(flow, source=source, guard=guard, gates=gates, evidence=evidence)
    try:
        async with flow.run():
            flow.enqueue(JobSpec(kind="scout_pull", payload={}))
            await _wait_until(
                lambda: any(
                    j.kind == "evidence_import" and j.status == "failed"
                    for j in flow.list_jobs(limit=50)
                )
            )
            job = next(
                j for j in flow.list_jobs(kind="evidence_import", limit=10) if j.status == "failed"
            )
            assert "paused" in job.last_error
            nodes_seen = {
                e.data.get("node") for e in flow.events(limit=200) if e.event == "evidence"
            }
            assert "evidence_import" in nodes_seen
    finally:
        flow.close()


async def test_missing_adapters_fail_visible(db_path, fake_clock):
    flow = _flow(db_path, fake_clock)
    try:
        from fusion_flow.nodes import AdmitNode, EvidenceImportNode, G1GateNode

        AdmitNode(flow, None).register()
        G1GateNode(flow, None).register()
        EvidenceImportNode(flow, None).register()

        async with flow.run():
            flow.enqueue(JobSpec(kind="admit", payload={"material": {"x": 1}}))
            await _wait_until(
                lambda: any(
                    j.kind == "admit" and j.status == "failed" for j in flow.list_jobs(limit=50)
                )
            )
            job = next(j for j in flow.list_jobs(kind="admit", limit=10))
            assert "no guard adapter" in job.last_error
    finally:
        flow.close()
