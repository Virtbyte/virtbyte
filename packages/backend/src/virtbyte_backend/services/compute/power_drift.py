"""
Confirm a power mismatch against the pinned host before changing VM intent.
"""

from dataclasses import dataclass

from sqlalchemy.ext.asyncio import AsyncSession

from virtbyte_backend.db import Database
from virtbyte_backend.domain.clock import Clock
from virtbyte_backend.domain.compute import fingerprint
from virtbyte_backend.domain.freshness import FreshnessPolicy
from virtbyte_backend.domain.operation_context import OperationContext
from virtbyte_backend.domain.reconciliation import DriftKind, RepairAction, power_assessment
from virtbyte_backend.domain.task_intent import TaskIntent
from virtbyte_backend.domain.task_request import TaskRequest
from virtbyte_backend.domain.vm_ref import VmRef
from virtbyte_backend.errors import GenerationConflictError, NodeUnavailableError, VmBusyError, VmNotFoundError
from virtbyte_backend.integrations.agent import AgentClient, AgentError
from virtbyte_backend.integrations.agent.base import AgentAddress
from virtbyte_backend.models.projections import VmView
from virtbyte_backend.repositories.nodes import NodeRepository
from virtbyte_backend.repositories.tasks import TaskRepository
from virtbyte_backend.repositories.vms import ManagedVmRepository
from virtbyte_backend.schemas.common import node_observation_stale, unix_ms
from virtbyte_backend.schemas.compute import PowerDecision, PowerDecisionResult, TaskAccepted
from virtbyte_backend.services.admission import Admission, require_current
from virtbyte_contracts.agent import CAPABILITY_DOMAIN_OBSERVATION
from virtbyte_contracts.commands import CommandKind
from virtbyte_contracts.observation import ObservedVm

__all__ = ["PowerDriftService"]


@dataclass(frozen=True, slots=True)
class PowerDriftService:
    """
    Perform the host read between short database transactions.
    """

    database: Database
    agents: AgentClient | None
    policy: FreshnessPolicy
    clock: Clock

    async def resolve(self, ref: VmRef, body: PowerDecision, context: OperationContext) -> PowerDecisionResult:
        """
        Repair a confirmed mismatch or accept the guest's current power state.

        :param ref: Project and managed VM identity.
        :param body: Operator decision and the observation it applies to.
        :param context: Audit identity and idempotency key.
        """
        request = TaskRequest(context, "vm.power_drift", fingerprint(vm=ref.vm_id, body=body))
        async with self.database.session() as session:
            admission = Admission(session, self.policy, self.clock)
            replay = await admission.replayed(ref.project_id, request)
            if replay is not None:
                return PowerDecisionResult(generation=replay.generation, task=TaskAccepted.of(replay, replayed=True))

            before, _ = await self._view(session, ref, body)

        observed = await self._observe(before)
        if observed.uuid != before.vm.libvirt_uuid or observed.state != body.observed_state:
            raise GenerationConflictError(str(ref.vm_id))

        async with self.database.transaction() as session:
            return await self._commit(session, before, body, request)

    async def _view(self, session: AsyncSession, ref: VmRef, body: PowerDecision) -> tuple[VmView, CommandKind]:
        """
        Require a fresh, idle VM still showing the exact mismatch selected by the operator.

        :param session: Current transaction.
        :param ref: Project and VM.
        :param body: Expected generation and state transition.
        """
        view = await ManagedVmRepository(session).view(ref.project_id, ref.vm_id)
        if view is None:
            raise VmNotFoundError(str(ref.vm_id))

        vm, guest = view.vm, view.guest
        require_current(vm, body.expected_generation)
        if view.active_task_id is not None:
            raise VmBusyError(str(vm.id))

        if node_observation_stale(view.node, self.clock(), self.policy):
            raise NodeUnavailableError("the host observation is stale")

        inactive = not vm.adopted or vm.deleted_at is not None
        if inactive or vm.drift_kind != DriftKind.POWER_MISMATCH:
            raise GenerationConflictError(str(vm.id))

        if guest is None or guest.state != body.observed_state:
            raise GenerationConflictError(str(vm.id))

        if unix_ms(guest.state_changed_at) != body.state_changed_at_unix_ms:
            raise GenerationConflictError(str(vm.id))

        plan = power_assessment(vm.desired_power, guest.state)
        if plan is None:
            raise GenerationConflictError(str(vm.id))

        kind = CommandKind.START if plan.repair_action is RepairAction.START else CommandKind.SHUTDOWN
        return view, kind

    async def _observe(self, view: VmView) -> ObservedVm:
        """
        Read the domain directly, falling back to a full sample on older agents.

        :param view: VM and pinned origin from the first transaction.
        """
        node = view.node
        if self.agents is None:
            raise NodeUnavailableError("agent communication is unavailable")

        address = AgentAddress(node.endpoint, node.certificate_sha256)
        try:
            if CAPABILITY_DOMAIN_OBSERVATION in node.capabilities:
                return await self.agents.observe_domain(address, view.vm.libvirt_uuid)

            sample = await self.agents.observe(address.endpoint, pin=address.pin)
        except AgentError as error:
            raise NodeUnavailableError(str(error)) from error

        if sample.hypervisor is not None:
            for guest in sample.hypervisor.vms:
                if guest.uuid == view.vm.libvirt_uuid:
                    return guest

        raise NodeUnavailableError("the host did not report this guest")

    async def _commit(
        self, session: AsyncSession, before: VmView, body: PowerDecision, request: TaskRequest
    ) -> PowerDecisionResult:
        """
        Fence the observation against concurrent host and VM changes before applying the decision.

        :param session: Write transaction.
        :param before: Snapshot used for the host request.
        :param body: Operator decision.
        :param request: Idempotency and audit identity.
        """
        ref = VmRef(before.vm.project_id, before.vm.id)
        admission = Admission(session, self.policy, self.clock)
        await NodeRepository(session).lock(before.node.id)
        await admission.lock_vm(ref.project_id, ref.vm_id)

        replay = await admission.replayed(ref.project_id, request)
        if replay is not None:
            return PowerDecisionResult(generation=replay.generation, task=TaskAccepted.of(replay, replayed=True))

        view, kind = await self._view(session, ref, body)
        if _identity(view) != _identity(before):
            raise GenerationConflictError(str(ref.vm_id))

        details: dict[str, object] = {
            "expected": view.vm.desired_power,
            "observed": body.observed_state,
            "decision": body.decision,
        }
        if body.decision == "accept":
            if body.observed_state == "paused":
                raise GenerationConflictError(str(ref.vm_id))

            view.vm.desired_power = body.observed_state
            view.vm.generation += 1
            view.vm.drift_kind = None
            view.vm.drift_detected_at = None

            TaskRepository(session).vm_event(
                ref, audit=request.context, action="vm.power_drift.accept", details=details
            )
            return PowerDecisionResult(generation=view.vm.generation)

        node = await admission.ready_node(view.node.id, kind)
        task = await admission.queue(view.vm, node, TaskIntent(kind))
        admission.record(task, request, details)
        return PowerDecisionResult(generation=task.generation, task=TaskAccepted.of(task, replayed=False))


def _identity(view: VmView) -> tuple[object, ...]:
    """
    Identify the domain and host whose state was checked.

    :param view: Managed VM and node snapshot.
    """
    return (
        view.vm.node_id,
        view.vm.libvirt_uuid,
        view.node.endpoint,
        view.node.certificate_sha256,
        view.vm.desired_power,
    )
