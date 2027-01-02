"""
Request-scoped operator task recovery.
"""

from typing import Annotated

from fastapi import Depends
from sqlalchemy.ext.asyncio import AsyncSession

from virtbyte_backend.db import Database
from virtbyte_backend.dependencies.services.compute_storage import get_admission
from virtbyte_backend.dependencies.session import get_db_session
from virtbyte_backend.dependencies.state import get_agent_client, get_clock, get_database, get_policy
from virtbyte_backend.domain.clock import Clock
from virtbyte_backend.domain.freshness import FreshnessPolicy
from virtbyte_backend.integrations.agent import AgentClient
from virtbyte_backend.services.admission import Admission
from virtbyte_backend.services.compute.operator_tasks import OperatorTaskCoordinator
from virtbyte_backend.services.compute.power_drift import PowerDriftService

__all__ = ["get_operator_tasks", "get_power_drift"]


def get_operator_tasks(
    session: Annotated[AsyncSession, Depends(get_db_session, scope="function")],
    admission: Annotated[Admission, Depends(get_admission)],
    clock: Annotated[Clock, Depends(get_clock)],
) -> OperatorTaskCoordinator:
    """
    Build the recovery coordinator.

    :param session: request transaction.
    :param admission: admission checks.
    :param clock: current time.
    :return: The recovery coordinator.
    """
    return OperatorTaskCoordinator(session, admission, clock)


def get_power_drift(
    database: Annotated[Database, Depends(get_database)],
    agents: Annotated[AgentClient | None, Depends(get_agent_client)],
    policy: Annotated[FreshnessPolicy, Depends(get_policy)],
    clock: Annotated[Clock, Depends(get_clock)],
) -> PowerDriftService:
    """
    Provide a power decision service with independent read and write transactions.

    :param database: Backend database.
    :param agents: Pinned agent transport.
    :param policy: Host freshness thresholds.
    :param clock: Current time.
    """
    return PowerDriftService(database, agents, policy, clock)
