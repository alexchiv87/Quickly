"""Explicit, state-bound recovery without rebuilding other campaigns' queues."""
from __future__ import annotations

import hashlib
import json
from datetime import date, datetime, timedelta, timezone
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, JsonValue, TypeAdapter, field_validator
from sqlalchemy import select, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql import Executable

from app.campaign_lead_status import campaign_lead_schedule_eligibility_clause
from app.database import get_db
from app.models import (
    Campaign, CampaignInbox, CampaignLead, CustomEmailOverride, EmailLog, Inbox,
    Lead, LeadReply, QueueSlot, Sequence, SequenceVariant,
)
from app.queue_logic import recalculate_queue_after_sequence_change_for_leads

router = APIRouter()
_json_value = TypeAdapter(JsonValue)
_LOCK = """LOCK TABLE campaign, campaign_inbox, campaign_lead, custom_email_override,
    email_log, inbox, lead, lead_reply, queue_slot, sequence, sequence_variant
    IN ACCESS EXCLUSIVE MODE NOWAIT"""


class RecoveryPreview(BaseModel):
    model_config = ConfigDict(strict=True, frozen=True, extra="forbid")
    state_sha256: str = Field(pattern=r"^[a-f0-9]{64}$")
    campaign_lead_ids: list[int]


class RecoveryApply(RecoveryPreview):
    campaign_lead_ids: list[Annotated[int, Field(gt=0)]] = Field(min_length=1, max_length=100)
    dispatch_not_before: AwareDatetime

    @field_validator("dispatch_not_before", mode="before")
    @classmethod
    def parse_dispatch_timestamp(cls, value: object) -> datetime:
        if isinstance(value, datetime):
            return value
        if not isinstance(value, str):
            raise ValueError("dispatch_not_before must be an offset-aware ISO timestamp")
        return datetime.fromisoformat(value)


class RecoveredSlot(BaseModel):
    model_config = ConfigDict(strict=True, frozen=True, extra="forbid")
    campaign_lead_id: int
    inbox_id: int
    sequence_index: int
    scheduled_at: datetime


class RecoveryResult(BaseModel):
    model_config = ConfigDict(strict=True, frozen=True, extra="forbid")
    slots: list[RecoveredSlot]


def _json_default(value: object) -> str:
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    raise TypeError(f"unsupported scheduling snapshot type: {type(value).__name__}")


async def _rows(db: AsyncSession, statement: Executable) -> list[JsonValue]:
    result = await db.execute(statement)
    return [_json_value.validate_json(json.dumps(dict(row._mapping), default=_json_default))
            for row in result]


async def _state(db: AsyncSession, campaign_id: int) -> RecoveryPreview:
    campaign = await db.get(Campaign, campaign_id)
    if campaign is None:
        raise HTTPException(404, "Campaign not found")
    if not campaign.paused:
        raise HTTPException(409, "Recovery requires a paused campaign; read state after an unknown result")
    cl_ids = select(CampaignLead.id).where(CampaignLead.campaign_id == campaign_id)
    lead_ids = select(CampaignLead.lead_id).where(CampaignLead.campaign_id == campaign_id)
    inbox_ids = select(CampaignInbox.inbox_id).where(CampaignInbox.campaign_id == campaign_id)
    sequence_ids = select(Sequence.id).where(Sequence.campaign_id == campaign_id)
    existing = await db.scalar(select(QueueSlot.id).where(QueueSlot.campaign_lead_id.in_(cl_ids)).limit(1))
    unresolved = await db.scalar(select(EmailLog.id).where(
        EmailLog.campaign_id == campaign_id, EmailLog.delivery_state != "sent").limit(1))
    if existing is not None or unresolved is not None:
        raise HTTPException(409, "Existing queue or unresolved delivery requires reconciliation")
    variants = await db.scalar(select(SequenceVariant.id).where(
        SequenceVariant.sequence_id.in_(sequence_ids)).limit(1))
    custom = await db.scalar(select(Sequence.id).where(
        Sequence.campaign_id == campaign_id, Sequence.sequence_type != "standard").limit(1))
    if variants is not None or custom is not None:
        raise HTTPException(409, "Queue recovery currently requires standard sequences without variants")
    inboxes = list((await db.scalars(select(Inbox).where(Inbox.id.in_(inbox_ids)))).all())
    if not inboxes or any(inbox.paused or inbox.max_jitter_seconds != 0 for inbox in inboxes):
        raise HTTPException(409, "Recovery requires ready inboxes with deterministic scheduling")
    eligible = list((await db.scalars(select(CampaignLead.id).join(Lead, Lead.id == CampaignLead.lead_id)
        .join(Campaign, Campaign.id == CampaignLead.campaign_id).where(
        CampaignLead.campaign_id == campaign_id,
        campaign_lead_schedule_eligibility_clause()).order_by(CampaignLead.id))).all())
    if not eligible or len(eligible) > 100:
        raise HTTPException(409, "Recovery requires one to one hundred eligible enrollments")

    snapshot: dict[str, JsonValue] = {}
    for model, predicate in (
        (Campaign, Campaign.id == campaign_id),
        (CampaignInbox, CampaignInbox.campaign_id == campaign_id),
        (CampaignLead, CampaignLead.campaign_id == campaign_id),
        (Lead, Lead.id.in_(lead_ids)),
        (LeadReply, LeadReply.campaign_id == campaign_id),
        (Sequence, Sequence.campaign_id == campaign_id),
        (SequenceVariant, SequenceVariant.sequence_id.in_(sequence_ids)),
        (CustomEmailOverride, CustomEmailOverride.campaign_lead_id.in_(cl_ids)),
        (EmailLog, (EmailLog.campaign_id == campaign_id) | EmailLog.inbox_id.in_(inbox_ids)),
    ):
        table = model.__table__
        snapshot[table.name] = await _rows(db, select(table).where(predicate).order_by(*table.primary_key))
    # All queue identities are protected, including campaigns on other senders.
    snapshot["queue"] = await _rows(db, select(QueueSlot.__table__).order_by(QueueSlot.id))
    # Scheduling state only; never read OAuth, SMTP or Beacon secrets for a fingerprint.
    snapshot["inboxes"] = await _rows(db, select(
        Inbox.id, Inbox.email, Inbox.display_name, Inbox.paused, Inbox.provider, Inbox.max_emails_per_day,
        Inbox.wait_minutes_between, Inbox.max_jitter_seconds, Inbox.created_at,
        Inbox.ramp_up_enabled, Inbox.ramp_up_start, Inbox.ramp_up_step_size,
        Inbox.ramp_up_started_at, Inbox.ramp_up_paused_at,
    ).where(Inbox.id.in_(inbox_ids)).order_by(Inbox.id))
    digest = hashlib.sha256(json.dumps(snapshot, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    return RecoveryPreview(state_sha256=digest, campaign_lead_ids=eligible)


def _require_postgres(db: AsyncSession) -> None:
    if db.get_bind().dialect.name != "postgresql":
        raise HTTPException(503, "Queue recovery requires PostgreSQL transaction locks")


@router.get("/{campaign_id}/queue-recovery", response_model=RecoveryPreview)
async def preview_recovery(campaign_id: int, db: AsyncSession = Depends(get_db)) -> RecoveryPreview:
    _require_postgres(db)
    async with db.begin():
        await db.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
        await db.execute(text("SET LOCAL statement_timeout = '5s'"))
        return await _state(db, campaign_id)


@router.post("/{campaign_id}/queue-recovery", response_model=RecoveryResult)
async def apply_recovery(
    campaign_id: int, data: RecoveryApply, db: AsyncSession = Depends(get_db),
) -> RecoveryResult:
    _require_postgres(db)
    now = datetime.now(timezone.utc)
    if data.dispatch_not_before < now + timedelta(minutes=15):
        raise HTTPException(422, "Reserve at least fifteen minutes for independent queue acceptance")
    try:
        async with db.begin():
            await db.execute(text("SET LOCAL statement_timeout = '5s'"))
            # These are native transaction locks: existing readers/writers cause a
            # refusal, and later readers/writers cannot observe a partial resume.
            await db.execute(text(_LOCK))
            current = await _state(db, campaign_id)
            if current.state_sha256 != data.state_sha256 or current.campaign_lead_ids != data.campaign_lead_ids:
                raise HTTPException(409, "Scheduling state changed; take a fresh preview")
            before = await _rows(db, select(QueueSlot.__table__).order_by(QueueSlot.id))
            campaign = await db.get(Campaign, campaign_id)
            assert campaign is not None
            campaign.paused = False
            await db.flush()
            await recalculate_queue_after_sequence_change_for_leads(db, data.campaign_lead_ids)
            slots = list((await db.scalars(select(QueueSlot).where(
                QueueSlot.campaign_lead_id.in_(data.campaign_lead_ids)).order_by(
                    QueueSlot.scheduled_date, QueueSlot.id))).all())
            after = await _rows(db, select(QueueSlot.__table__).where(
                QueueSlot.campaign_lead_id.notin_(data.campaign_lead_ids)).order_by(QueueSlot.id))
            if before != after or {slot.campaign_lead_id for slot in slots} != set(data.campaign_lead_ids):
                raise HTTPException(409, "Scoped scheduling did not preserve queue ownership or cover every enrollment")
            if any(slot.scheduled_date.replace(tzinfo=timezone.utc) < data.dispatch_not_before for slot in slots):
                raise HTTPException(409, "Native slots precede the independent acceptance window")
            return RecoveryResult(slots=[RecoveredSlot(
                campaign_lead_id=slot.campaign_lead_id, inbox_id=slot.inbox_id,
                sequence_index=slot.sequence_index, scheduled_at=slot.scheduled_date.replace(tzinfo=timezone.utc),
            ) for slot in slots])
    except DBAPIError as error:
        if getattr(error.orig, "sqlstate", None) == "55P03":
            raise HTTPException(409, "Scheduling is busy; recovery made no changes") from error
        raise
