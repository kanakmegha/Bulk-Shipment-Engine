"""Streaming Result CSV export for Bulk Shipment Enrichment jobs.

Produces one output row per original CSV input row ordered by ``row_index``,
preserving duplicate input rows and ``order_id``, and supports partial downloads
while a job is still running.
"""

from __future__ import annotations

import csv
import io
import uuid
from collections.abc import Iterator
from datetime import datetime

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from app.models import (
    AddressValidation,
    JobRow,
    JobShipment,
    Shipment,
    ShipmentEvent,
)

RESULT_CSV_HEADERS = [
    "row_index",
    "tracking_number",
    "normalized_tracking_number",
    "order_id",
    "status",
    "carrier",
    "shipment_status",
    "origin",
    "destination",
    "event_count",
    "first_scan_at",
    "last_event_at",
    "last_event_location",
    "address_validation_status",
    "normalized_address",
    "error",
]


def _fmt_dt(dt: datetime | None) -> str:
    return dt.isoformat() if dt is not None else ""


def _fmt_addr(addr: dict | None) -> str:
    if not addr or not isinstance(addr, dict):
        return ""
    parts = [
        str(addr[k]).strip()
        for k in ("line1", "city", "state", "postal_code", "country")
        if addr.get(k)
    ]
    return ", ".join(parts)


def iter_job_result_csv(
    db: Session,
    job_id: uuid.UUID,
    *,
    chunk_size: int = 500,
) -> Iterator[str]:
    """Yield CSV lines for a job in bounded row_index chunks."""
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(RESULT_CSV_HEADERS)
    yield buf.getvalue()
    buf.seek(0)
    buf.truncate(0)

    last_row_index = -1

    while True:
        rows = db.execute(
            select(JobRow, JobShipment, Shipment, AddressValidation)
            .outerjoin(JobShipment, JobRow.job_shipment_id == JobShipment.id)
            .outerjoin(Shipment, JobShipment.shipment_id == Shipment.id)
            .outerjoin(
                AddressValidation,
                JobShipment.address_validation_id == AddressValidation.id,
            )
            .where(
                JobRow.job_id == job_id,
                JobRow.row_index > last_row_index,
            )
            .order_by(JobRow.row_index.asc())
            .limit(chunk_size)
        ).all()

        if not rows:
            break

        shipment_ids = list(
            {shipment.id for _, _, shipment, _ in rows if shipment is not None}
        )
        first_scan_by_shipment: dict[uuid.UUID, datetime] = {}
        if shipment_ids:
            scan_rows = db.execute(
                select(
                    ShipmentEvent.shipment_id,
                    func.min(ShipmentEvent.occurred_at),
                )
                .where(ShipmentEvent.shipment_id.in_(shipment_ids))
                .group_by(ShipmentEvent.shipment_id)
            ).all()
            first_scan_by_shipment = {
                sid: min_dt for sid, min_dt in scan_rows if min_dt is not None
            }

        for jr, js, shipment, av in rows:
            last_row_index = jr.row_index
            first_scan = (
                first_scan_by_shipment.get(shipment.id)
                if shipment is not None
                else None
            )
            addr_status = ""
            if av is not None:
                addr_status = av.validation_status
            elif js is not None:
                addr_status = js.address_status

            norm_addr = ""
            if av is not None:
                norm_addr = _fmt_addr(av.normalized_address)

            err = jr.error or (getattr(js, "error", None) if js is not None else None) or ""

            writer.writerow(
                [
                    jr.row_index,
                    jr.raw_tracking_number,
                    jr.normalized_tracking_number or "",
                    jr.order_id or "",
                    jr.processing_status,
                    shipment.carrier if shipment is not None else "",
                    shipment.status if shipment is not None else "",
                    _fmt_addr(shipment.origin) if shipment is not None else "",
                    _fmt_addr(shipment.destination) if shipment is not None else "",
                    shipment.event_count if shipment is not None else "",
                    _fmt_dt(first_scan),
                    _fmt_dt(shipment.latest_event_at) if shipment is not None else "",
                    (shipment.latest_event_location or "") if shipment is not None else "",
                    addr_status,
                    norm_addr,
                    err,
                ]
            )

        yield buf.getvalue()
        buf.seek(0)
        buf.truncate(0)
