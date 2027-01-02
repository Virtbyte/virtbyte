"""
Request-scoped providers for backup operations and isolated recovery.
"""

from typing import Annotated

from fastapi import Depends
from sqlalchemy.ext.asyncio import AsyncSession

from virtbyte_backend.dependencies.services.compute_storage import get_admission, get_management_service
from virtbyte_backend.dependencies.session import get_db_session
from virtbyte_backend.dependencies.state import get_clock, get_policy, get_settings
from virtbyte_backend.domain.clock import Clock
from virtbyte_backend.domain.freshness import FreshnessPolicy
from virtbyte_backend.services.admission import Admission
from virtbyte_backend.services.backups import BackupService, RecoveryCoordinator
from virtbyte_backend.services.management import ManagementService
from virtbyte_backend.services.provisioning.placement import PlacementPolicy
from virtbyte_backend.settings import BackendSettings

__all__ = ["get_backup_recovery", "get_backup_service"]


def get_backup_recovery(
    session: Annotated[AsyncSession, Depends(get_db_session, scope="function")],
    admission: Annotated[Admission, Depends(get_admission)],
    policy: Annotated[FreshnessPolicy, Depends(get_policy)],
    clock: Annotated[Clock, Depends(get_clock)],
    settings: Annotated[BackendSettings, Depends(get_settings)],
) -> RecoveryCoordinator:
    """
    Bind isolated backup recovery to the request and placement policy.

    :param session: Request database session.
    :param admission: Shared task admission.
    :param policy: Host freshness thresholds.
    :param clock: Current time.
    :param settings: Host virtualization requirements.
    """
    return RecoveryCoordinator(session, admission, PlacementPolicy(policy, settings.provision_requires_kvm), clock)


def get_backup_service(
    session: Annotated[AsyncSession, Depends(get_db_session, scope="function")],
    admission: Annotated[Admission, Depends(get_admission)],
    management: Annotated[ManagementService, Depends(get_management_service)],
    clock: Annotated[Clock, Depends(get_clock)],
) -> BackupService:
    """
    Build the VM backup and schedule service.

    :param session: request database session.
    :param admission: VM locking, node readiness and task queueing helpers.
    :param management: stopped-guest verification.
    :param clock: source of current UTC time.
    """
    return BackupService(session, admission, management, clock)
