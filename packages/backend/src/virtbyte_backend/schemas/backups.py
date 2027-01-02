"""
Request and response schemas for VM backups and backup schedules.
"""

from typing import Annotated, Self
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, StringConstraints, model_validator

from virtbyte_backend.models import BackupSchedule, OperationTask, VmBackup
from virtbyte_backend.schemas.common import unix_ms
from virtbyte_backend.schemas.compute import TaskAccepted
from virtbyte_contracts.commands import RecoveryReport

__all__ = [
    "BackupAccepted",
    "BackupCreate",
    "BackupDelete",
    "BackupRecovery",
    "BackupRestore",
    "BackupScheduleCreate",
    "BackupScheduleView",
    "BackupView",
]


class BackupView(BaseModel):
    """
    A checksummed VM backup record.
    """

    id: UUID
    vm_id: UUID
    node_id: UUID
    schedule_id: UUID | None
    name: str
    state: str
    size_bytes: int | None
    checksums: dict[str, str]
    error: str | None
    last_drill: RecoveryReport | None = None
    created_at_unix_ms: int
    completed_at_unix_ms: int | None

    @classmethod
    def of(cls, backup: VmBackup) -> BackupView:
        """
        Build the API representation of one backup row.

        :param backup: backup ORM model.
        :return: The API representation of one backup row.
        """
        return cls(
            id=backup.id,
            vm_id=backup.vm_id,
            node_id=backup.node_id,
            schedule_id=backup.schedule_id,
            name=backup.name,
            state=backup.state,
            size_bytes=backup.size_bytes,
            checksums=dict(backup.checksums or {}),
            error=backup.error,
            last_drill=RecoveryReport.model_validate(backup.last_drill) if backup.last_drill else None,
            created_at_unix_ms=unix_ms(backup.created_at),
            completed_at_unix_ms=unix_ms(backup.completed_at) if backup.completed_at else None,
        )


class BackupAccepted(TaskAccepted):
    """
    A queued durable backup command.
    """

    backup_id: UUID

    @classmethod
    def for_backup(cls, task: OperationTask, backup_id: UUID, *, replayed: bool) -> BackupAccepted:
        """
        Build an acceptance response referencing ``backup_id``.

        :param task: queued task row.
        :param backup_id: backup UUID.
        :param replayed: whether an idempotency key matched an existing task.
        :return: An acceptance response referencing ``backup_id``.
        """
        base = TaskAccepted.of(task, replayed=replayed)
        return cls(**base.model_dump(), backup_id=backup_id)


class BackupCreate(BaseModel):
    """
    Queue an exported checksummed backup for a stopped VM.
    """

    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1, max_length=128)
    expected_generation: int = Field(ge=1)
    quiesce: bool = False


class BackupRecovery(BaseModel):
    """
    Recover a stopped, network-isolated copy or run an automatically cleaned up boot drill.
    """

    model_config = ConfigDict(extra="forbid")
    expected_generation: int = Field(ge=1)
    name: Annotated[str, StringConstraints(pattern=r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")] | None = None
    drill: bool = False

    @model_validator(mode="after")
    def _check_name(self) -> Self:
        """
        Require an operator-selected name only for a persistent recovery.
        """
        if self.drill == (self.name is not None):
            raise ValueError("specify a name for restore as new or select a drill without a name")

        return self


class BackupRestore(BaseModel):
    """
    Restore a stopped VM's disks from a verified backup archive.
    """

    model_config = ConfigDict(extra="forbid")

    confirmation_name: str = Field(min_length=1, max_length=128)
    expected_generation: int = Field(ge=1)


class BackupDelete(BaseModel):
    """
    Delete a backup archive and record.
    """

    model_config = ConfigDict(extra="forbid")

    expected_generation: int = Field(ge=1)


class BackupScheduleCreate(BaseModel):
    """
    Create a recurring backup schedule with retention pruning.
    """

    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1, max_length=128)
    cron_expr: str = Field(min_length=9, max_length=64)
    retention_count: int = Field(default=7, ge=1, le=100)


class BackupScheduleView(BaseModel):
    """
    A recurring backup schedule attached to a VM.
    """

    id: UUID
    vm_id: UUID
    name: str
    cron_expr: str
    retention_count: int
    enabled: bool
    last_run_at_unix_ms: int | None
    next_run_at_unix_ms: int
    created_at_unix_ms: int

    @classmethod
    def of(cls, schedule: BackupSchedule) -> BackupScheduleView:
        """
        Build the API representation of one schedule row.

        :param schedule: backup schedule ORM model.
        :return: The API representation of one schedule row.
        """
        return cls(
            id=schedule.id,
            vm_id=schedule.vm_id,
            name=schedule.name,
            cron_expr=schedule.cron_expr,
            retention_count=schedule.retention_count,
            enabled=schedule.enabled,
            last_run_at_unix_ms=unix_ms(schedule.last_run_at) if schedule.last_run_at else None,
            next_run_at_unix_ms=unix_ms(schedule.next_run_at),
            created_at_unix_ms=unix_ms(schedule.created_at),
        )
