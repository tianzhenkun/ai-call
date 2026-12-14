from __future__ import annotations

from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from app.services.ai_call.runtime_control.command_repository import CommandClaim
from app.services.ai_call.runtime_control.dialogue_bridge import (
    OwnerDialogueFinalizeResult,
)
from app.services.ai_call.runtime_control.effect_repository import (
    EffectClaim,
    EffectSpec,
    ProviderObservationKind,
)
from app.services.ai_call.runtime_control.handlers import EndCallHandler, StartCallHandler
from app.services.ai_call.runtime_control.owner_repository import OwnerLease
from app.services.ai_call.runtime_control.provider_stub import (
    DeterministicDbOnlyProviderStub,
    DeterministicWebProviderStub,
    ScriptedProviderStub,
    StubObservationKind,
)
from app.services.ai_call.runtime_control.runtime_service import (
    _default_start_specs,
)
from app.services.ai_call.runtime_control.start_readiness_repository import (
    StubStartReadiness,
)


def _effect_claim(
    *,
    effect_id: int = 1,
    effect_type: str = "CREATE_ROOM",
    resource_key: str = "room:call-a:g1",
) -> EffectClaim:
    now = datetime.now(timezone.utc)
    return EffectClaim(
        effect_id=effect_id,
        tenant_id="tenant-a",
        call_id="call-a",
        effect_type=effect_type,
        processing_owner_id="runtime-a",
        processing_fencing_token=1,
        processing_token="effect-token",
        processing_expires_at=now,
        source_create_effect_id=None,
        create_protection_deadline_at=None,
        attempt_count=1,
        reconcile_only=False,
        provider_namespace="stub:test",
        resource_key=resource_key,
    )


def _command_claim(command_type: str) -> CommandClaim:
    now = datetime.now(timezone.utc)
    return CommandClaim(
        command_id=10,
        tenant_id="tenant-a",
        call_id="call-a",
        command_seq=1 if command_type == "START_CALL" else 2,
        command_type=command_type,
        processing_owner_id="runtime-a",
        processing_fencing_token=1,
        processing_token="command-token",
        processing_expires_at=now,
        payload_json=None,
        attempt_count=1,
    )


def _owner_lease() -> OwnerLease:
    return OwnerLease(
        tenant_id="tenant-a",
        call_id="call-a",
        owner_id="runtime-a",
        fencing_token=1,
        lease_expires_at=datetime.now(timezone.utc),
        capacity_class="active",
    )


class _FakeSession:
    def __init__(self) -> None:
        self.record = SimpleNamespace(
            status="ending",
            end_reason=None,
            answered_at=None,
            terminal_requested_at=None,
            ended_at=None,
            duration_ms=None,
        )

    async def scalar(self, statement):
        if "clock_timestamp" in str(statement):
            return datetime.now(timezone.utc)
        return self.record


class _Transaction:
    def __init__(self, factory: _FakeSessionFactory) -> None:
        self.factory = factory

    async def __aenter__(self):
        self.factory.active_transactions += 1
        return self.factory.session

    async def __aexit__(self, exc_type, exc, traceback):
        self.factory.active_transactions -= 1


class _FakeSessionFactory:
    def __init__(self) -> None:
        self.session = _FakeSession()
        self.active_transactions = 0

    def begin(self):
        return _Transaction(self)


class _FakeEffectRepository:
    def __init__(self, claims: list[EffectClaim], *, clean: bool) -> None:
        self.claims = claims
        self.clean = clean
        self.registered: list[EffectSpec] = []
        self.submitted: list[tuple[EffectClaim, object]] = []
        self.end_graph_registered = False

    async def register(self, command_claim, spec):
        self.registered.append(spec)

    async def register_end_graph(self, command_claim):
        self.end_graph_registered = True
        return []

    async def claim_next(self, owner_lease):
        return self.claims.pop(0) if self.claims else None

    async def submit(self, claim, observation):
        self.submitted.append((claim, observation))
        return True

    async def mark_cleanup_clean(self, owner_lease):
        return self.clean


class _FakeCommandRepository:
    def __init__(self) -> None:
        self.decisions = []

    async def complete(self, claim, decision):
        self.decisions.append(decision)
        return True


class _FakeDialogueRepository:
    def __init__(self) -> None:
        self.finalized = []

    async def finalize(self, fence, *, status, error=None):
        self.finalized.append((fence, status, error))
        return True


class _FakeStartReadinessRepository:
    def __init__(self, readiness: StubStartReadiness | None) -> None:
        self.readiness = readiness
        self.inspected = []
        self.persisted = []

    async def inspect_applied_effects(self, command_claim, owner_lease, specs):
        self.inspected.append((command_claim, owner_lease, specs))
        return self.readiness

    async def persist_stub_ready(self, command_claim, owner_lease, readiness):
        self.persisted.append((command_claim, owner_lease, readiness))
        return True


class _FakeRecoveryOwnerRepository:
    async def park_attention(self, lease, retry_after) -> bool:
        return False


class _AssertingProvider(ScriptedProviderStub):
    def __init__(self, factory: _FakeSessionFactory, script) -> None:
        super().__init__(script)
        self.factory = factory

    async def apply(self, effect):
        assert self.factory.active_transactions == 0
        return await super().apply(effect)


@pytest.mark.anyio
async def test_scripted_provider_stub_returns_only_scripted_facts() -> None:
    stub = ScriptedProviderStub(
        {"room:call-a:g1": [StubObservationKind.RESOURCE_PRESENT]}
    )

    observation = await stub.apply(_effect_claim())

    assert observation.kind == "RESOURCE_PRESENT"
    assert stub.calls == [
        {
            "provider_namespace": "stub:test",
            "effect_type": "CREATE_ROOM",
            "resource_key": "room:call-a:g1",
        }
    ]


@pytest.mark.anyio
async def test_scripted_provider_stub_rejects_unscripted_network_like_calls() -> None:
    stub = ScriptedProviderStub({})

    with pytest.raises(LookupError):
        await stub.apply(_effect_claim())


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("effect_type", "resource_key"),
    [
        ("CREATE_ROOM", "room:call-a:g1"),
        ("ATTACH_AGENT_PARTICIPANT", "agent:call-a:g1"),
    ],
)
async def test_deterministic_web_provider_stub_returns_stable_created_resource(
    effect_type: str,
    resource_key: str,
) -> None:
    stub = DeterministicWebProviderStub()

    observation = await stub.apply(
        _effect_claim(effect_type=effect_type, resource_key=resource_key)
    )

    assert observation.kind is ProviderObservationKind.RESOURCE_PRESENT
    assert observation.provider_reference == f"stub:{resource_key}"


@pytest.mark.anyio
@pytest.mark.parametrize(
    "effect_type",
    ["DISCONNECT_AGENT_PARTICIPANT", "DELETE_ROOM"],
)
async def test_deterministic_web_provider_stub_confirms_destroy(
    effect_type: str,
) -> None:
    observation = await DeterministicWebProviderStub().apply(
        _effect_claim(effect_type=effect_type)
    )

    assert observation.kind is ProviderObservationKind.TERMINAL_CONFIRMED
    assert observation.provider_reference is None


@pytest.mark.anyio
@pytest.mark.parametrize(
    "effect_type",
    [
        "CREATE_SIP_PARTICIPANT",
        "START_EGRESS",
        "START_TRACK_EGRESS",
        "UNKNOWN_EFFECT",
    ],
)
async def test_deterministic_web_provider_stub_rejects_non_web_effects(
    effect_type: str,
) -> None:
    with pytest.raises(LookupError, match=effect_type):
        await DeterministicWebProviderStub().apply(
            _effect_claim(effect_type=effect_type)
        )


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("effect_type", "expected_kind"),
    [
        ("CREATE_SIP_PARTICIPANT", ProviderObservationKind.RESOURCE_PRESENT),
        ("HANGUP_SIP", ProviderObservationKind.TERMINAL_CONFIRMED),
    ],
)
async def test_db_only_provider_stub_supports_direct_sip_effects(
    effect_type: str,
    expected_kind: ProviderObservationKind,
) -> None:
    observation = await DeterministicDbOnlyProviderStub().apply(
        _effect_claim(effect_type=effect_type, resource_key="sip:call-a:g1")
    )

    assert observation.kind is expected_kind


@pytest.mark.anyio
async def test_outbound_start_specs_use_only_db_stub_resource_facts() -> None:
    lease = _owner_lease()
    specs = _default_start_specs(
        "call-a",
        lease,
        "runtime-a",
        entry_type="outbound",
    )
    stub = DeterministicDbOnlyProviderStub()

    for effect_id, spec in enumerate(specs, start=1):
        observation = await stub.apply(
            _effect_claim(
                effect_id=effect_id,
                effect_type=spec.effect_type,
                resource_key=spec.resource_key,
            )
        )
        assert observation.kind is ProviderObservationKind.RESOURCE_PRESENT

    assert [spec.effect_type for spec in specs] == [
        "CREATE_ROOM",
        "ATTACH_AGENT_PARTICIPANT",
        "CREATE_SIP_PARTICIPANT",
    ]
    assert all(
        set(call) == {"provider_namespace", "effect_type", "resource_key"}
        for call in stub.calls
    )
    assert "13800138001" not in repr(stub.calls)


def test_db_only_stubs_never_enable_recording_effects() -> None:
    assert DeterministicWebProviderStub().main_recording_enabled is False
    assert DeterministicDbOnlyProviderStub().main_recording_enabled is False
    assert ScriptedProviderStub({}).main_recording_enabled is False
    assert {
        spec.effect_type
        for spec in _default_start_specs(
            "call-a",
            _owner_lease(),
            "runtime-a",
            entry_type="outbound",
        )
    }.isdisjoint({"START_EGRESS", "START_TRACK_EGRESS"})


@pytest.mark.anyio
async def test_start_handler_commits_before_stub_and_completes_after_effects() -> None:
    factory = _FakeSessionFactory()
    effect_repository = _FakeEffectRepository(
        [
            _effect_claim(),
            _effect_claim(
                effect_id=2,
                effect_type="ATTACH_AGENT_PARTICIPANT",
                resource_key="agent:call-a:g1",
            ),
        ],
        clean=False,
    )
    command_repository = _FakeCommandRepository()
    readiness = StubStartReadiness(
        applied_effect_count=2,
        agent_participant_identity="agent-call-a-g1",
        agent_participant_sid="stub:agent:call-a:g1",
        agent_audio_track_sid="stub-track-call-a-g1",
    )
    readiness_repository = _FakeStartReadinessRepository(readiness)
    provider = _AssertingProvider(
        factory,
        {
            "room:call-a:g1": [StubObservationKind.RESOURCE_PRESENT],
            "agent:call-a:g1": [StubObservationKind.RESOURCE_PRESENT],
        },
    )
    specs = [
        EffectSpec(
            effect_type="CREATE_ROOM",
            idempotency_key="room",
            provider_namespace="stub:test",
            provider_idempotency_key="room",
            resource_key="room:call-a:g1",
            resource_generation=1,
        ),
        EffectSpec(
            effect_type="ATTACH_AGENT_PARTICIPANT",
            idempotency_key="agent",
            provider_namespace="stub:test",
            provider_idempotency_key="agent",
            resource_key="agent:call-a:g1",
            resource_generation=1,
        ),
    ]

    result = await StartCallHandler(
        factory,
        provider,
        effect_repository_factory=lambda session: effect_repository,
        command_repository_factory=lambda session: command_repository,
        readiness_repository_factory=lambda session: readiness_repository,
    ).handle(_command_claim("START_CALL"), _owner_lease(), specs)

    assert result.command_completed is True
    assert result.applied_effect_count == 2
    assert len(effect_repository.registered) == 2
    assert command_repository.decisions[0].status == "SUCCEEDED"
    assert len(readiness_repository.inspected) == 1
    assert readiness_repository.persisted[0][2] == readiness


@pytest.mark.anyio
async def test_start_handler_recovers_ready_from_already_applied_effects() -> None:
    factory = _FakeSessionFactory()
    effect_repository = _FakeEffectRepository([], clean=False)
    command_repository = _FakeCommandRepository()
    readiness = StubStartReadiness(
        applied_effect_count=2,
        agent_participant_identity="agent-call-a-g1",
        agent_participant_sid="stub:agent:call-a:g1",
        agent_audio_track_sid="stub-track-call-a-g1",
    )
    readiness_repository = _FakeStartReadinessRepository(readiness)
    specs = [
        EffectSpec(
            effect_type="CREATE_ROOM",
            idempotency_key="room",
            provider_namespace="stub:test",
            provider_idempotency_key="room",
            resource_key="room:call-a:g1",
            resource_generation=1,
        ),
        EffectSpec(
            effect_type="ATTACH_AGENT_PARTICIPANT",
            idempotency_key="agent",
            provider_namespace="stub:test",
            provider_idempotency_key="agent",
            resource_key="agent:call-a:g1",
            resource_generation=1,
        ),
    ]

    result = await StartCallHandler(
        factory,
        ScriptedProviderStub({}),
        effect_repository_factory=lambda session: effect_repository,
        command_repository_factory=lambda session: command_repository,
        readiness_repository_factory=lambda session: readiness_repository,
    ).handle(_command_claim("START_CALL"), _owner_lease(), specs)

    assert result.command_completed is True
    assert result.applied_effect_count == 2
    assert command_repository.decisions[0].status == "SUCCEEDED"
    assert readiness_repository.persisted[0][2] == readiness


@pytest.mark.anyio
async def test_end_handler_persists_connected_duration(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from app.services.ai_call.runtime_control import handlers

    answered_at = datetime(2026, 8, 3, 1, 0, tzinfo=timezone.utc)
    ended_at = datetime(2026, 8, 3, 1, 2, 7, 96_000, tzinfo=timezone.utc)

    async def _fixed_database_time(_session) -> datetime:
        return ended_at

    monkeypatch.setattr(handlers, "read_database_time", _fixed_database_time)
    factory = _FakeSessionFactory()
    factory.session.record.answered_at = answered_at

    result = await EndCallHandler(
        factory,
        ScriptedProviderStub({}),
        effect_repository_factory=lambda session: _FakeEffectRepository([], clean=True),
        command_repository_factory=lambda session: _FakeCommandRepository(),
        recovery_owner_repository_factory=lambda session: _FakeRecoveryOwnerRepository(),
        dialogue_repository_factory=lambda session: _FakeDialogueRepository(),
    ).handle(_command_claim("END_CALL"), _owner_lease())

    assert result.logical_end_completed is True
    assert factory.session.record.ended_at == ended_at
    assert factory.session.record.duration_ms == 127_096


@pytest.mark.anyio
async def test_end_handler_excludes_resource_cleanup_from_connected_duration(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from app.services.ai_call.runtime_control import handlers

    answered_at = datetime(2026, 8, 27, 2, 30, 24, 664_000, tzinfo=timezone.utc)
    session_ended_at = datetime(2026, 8, 27, 2, 33, 49, 130_000, tzinfo=timezone.utc)
    cleanup_ended_at = datetime(2026, 8, 27, 2, 33, 56, 72_000, tzinfo=timezone.utc)

    async def _fixed_database_time(_session) -> datetime:
        return cleanup_ended_at

    monkeypatch.setattr(handlers, "read_database_time", _fixed_database_time)
    factory = _FakeSessionFactory()
    factory.session.record.answered_at = answered_at
    factory.session.record.terminal_requested_at = session_ended_at

    await EndCallHandler(
        factory,
        ScriptedProviderStub({}),
        effect_repository_factory=lambda session: _FakeEffectRepository([], clean=True),
        command_repository_factory=lambda session: _FakeCommandRepository(),
        recovery_owner_repository_factory=lambda session: _FakeRecoveryOwnerRepository(),
        dialogue_repository_factory=lambda session: _FakeDialogueRepository(),
    ).handle(_command_claim("END_CALL"), _owner_lease())

    assert factory.session.record.ended_at == session_ended_at
    assert factory.session.record.duration_ms == 204_466


@pytest.mark.anyio
async def test_end_handler_fences_stub_empty_dialogue_before_cleanup() -> None:
    factory = _FakeSessionFactory()
    dialogue_repository = _FakeDialogueRepository()
    provider = ScriptedProviderStub({})

    result = await EndCallHandler(
        factory,
        provider,
        effect_repository_factory=lambda session: _FakeEffectRepository([], clean=True),
        command_repository_factory=lambda session: _FakeCommandRepository(),
        recovery_owner_repository_factory=lambda session: _FakeRecoveryOwnerRepository(),
        dialogue_repository_factory=lambda session: dialogue_repository,
    ).handle(_command_claim("END_CALL"), _owner_lease())

    assert result.resource_cleanup_status == "clean"
    assert provider.dialogue_bridge_started is False
    assert len(dialogue_repository.finalized) == 1
    fence, status, error = dialogue_repository.finalized[0]
    assert (fence.tenant_id, fence.call_id, fence.owner_id, fence.fencing_token) == (
        "tenant-a",
        "call-a",
        "runtime-a",
        1,
    )
    assert (status, error) == ("complete", None)
    assert await provider.finalize_dialogue(
        _owner_lease(),
        ended_at=datetime.now(timezone.utc),
    ) == OwnerDialogueFinalizeResult("complete", 0, 0)


@pytest.mark.anyio
async def test_end_handler_separates_logical_end_from_cleanup_status() -> None:
    factory = _FakeSessionFactory()
    effect_repository = _FakeEffectRepository(
        [
            _effect_claim(
                effect_type="DELETE_ROOM",
                resource_key="room:call-a:g1",
            )
        ],
        clean=False,
    )
    command_repository = _FakeCommandRepository()
    provider = _AssertingProvider(
        factory,
        {"room:call-a:g1": [StubObservationKind.REQUEST_ACCEPTED]},
    )

    result = await EndCallHandler(
        factory,
        provider,
        effect_repository_factory=lambda session: effect_repository,
        command_repository_factory=lambda session: command_repository,
        recovery_owner_repository_factory=lambda session: _FakeRecoveryOwnerRepository(),
        dialogue_repository_factory=lambda session: _FakeDialogueRepository(),
    ).handle(_command_claim("END_CALL"), _owner_lease())

    assert result.logical_end_completed is True
    assert result.resource_cleanup_status == "reconciling"
    assert effect_repository.end_graph_registered is True
    assert factory.session.record.status == "completed"
    assert factory.session.record.duration_ms is None
