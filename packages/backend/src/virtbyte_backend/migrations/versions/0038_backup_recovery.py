"""
Add isolated backup recovery tasks and the latest drill report.

Revision ID: 0038
Revises: 0037
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB

revision = "0038"
down_revision = "0037"

PREVIOUS_KINDS = (
    "'claim', 'start', 'shutdown', 'provision', 'force_stop', 'configure', 'delete', 'cleanup',"
    " 'snapshot_create', 'snapshot_revert', 'snapshot_delete', 'backup_create', 'backup_restore',"
    " 'backup_delete', 'disk_move', 'ova_export', 'hot_plug_cpu_mem', 'hot_plug_device',"
    " 'disk_resize', 'vm_clone', 'live_migrate', 'ft_configure', 'reboot', 'force_reboot'"
)
NEXT_KINDS = f"{PREVIOUS_KINDS}, 'backup_recover'"


def upgrade() -> None:
    """
    Allow recovery tasks and persist the last drill per backup.
    """
    op.add_column("vm_backups", sa.Column("last_drill", JSONB(), nullable=True))
    op.drop_constraint("ck_operation_tasks_kind_known", "operation_tasks")
    op.create_check_constraint("kind_known", "operation_tasks", f"kind IN ({NEXT_KINDS})")


def downgrade() -> None:
    """
    Restore the earlier task kind constraint after recovery history has been removed.
    """
    op.drop_constraint("ck_operation_tasks_kind_known", "operation_tasks")
    op.create_check_constraint("kind_known", "operation_tasks", f"kind IN ({PREVIOUS_KINDS})")
    op.drop_column("vm_backups", "last_drill")
