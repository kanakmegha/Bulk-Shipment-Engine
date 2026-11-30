"""Enforce global concurrency bucket and address validation batch size limit.

Revision ID: 0003_concurrency_batch_limits
Revises: 0002_enrichment_and_queue
Create Date: 2026-11-30 16:25:00.000000

"""
from typing import Sequence, Union

from alembic import op

# revision identifiers, used by Alembic.
revision: str = "0003_concurrency_batch_limits"
down_revision: Union[str, None] = "0002_enrichment_and_queue"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.drop_constraint(
        "ck_rate_limit_state_bucket_name_valid",
        "rate_limit_state",
        type_="check",
    )
    op.create_check_constraint(
        "ck_rate_limit_state_bucket_name_valid",
        "rate_limit_state",
        "bucket_name IN ('global', 'core', 'validate')",
    )
    op.create_check_constraint(
        "ck_rate_limit_state_in_flight_lte_max",
        "rate_limit_state",
        "in_flight_count <= max_concurrency",
    )
    op.execute(
        "INSERT INTO rate_limit_state "
        "(bucket_name, sustained_rate_per_sec, burst_capacity, available_tokens, max_concurrency) "
        "VALUES ('global', 50.00, 100, 100.0000, 16) "
        "ON CONFLICT (bucket_name) DO NOTHING"
    )

    op.create_check_constraint(
        "ck_processing_task_items_address_batch_limit",
        "processing_task_items",
        "address_fingerprint IS NULL OR item_index < 10",
    )


def downgrade() -> None:
    op.drop_constraint(
        "ck_processing_task_items_address_batch_limit",
        "processing_task_items",
        type_="check",
    )

    op.execute("DELETE FROM rate_limit_state WHERE bucket_name = 'global'")
    op.drop_constraint(
        "ck_rate_limit_state_in_flight_lte_max",
        "rate_limit_state",
        type_="check",
    )
    op.drop_constraint(
        "ck_rate_limit_state_bucket_name_valid",
        "rate_limit_state",
        type_="check",
    )
    op.create_check_constraint(
        "ck_rate_limit_state_bucket_name_valid",
        "rate_limit_state",
        "bucket_name IN ('core', 'validate')",
    )
