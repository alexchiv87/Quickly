"""Routed queue-recovery contract on disposable PostgreSQL; no app lifespan."""
from __future__ import annotations

import os
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

import httpx
from fastapi import FastAPI
from pydantic import JsonValue, TypeAdapter
from sqlalchemy import select

from app.database import AsyncSessionLocal, Base, engine
from app.models import Campaign, CampaignInbox, CampaignLead, EmailLog, Inbox, Lead, QueueSlot, Sequence
from app.routers.campaigns import router


@unittest.skipUnless(os.environ.get("TEST_DATABASE_URL", "").endswith("/growth_probe"),
                     "requires the explicitly named disposable PostgreSQL database")
class QueueRecoveryTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.assertEqual(engine.dialect.name, "postgresql")
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.drop_all)
            await conn.run_sync(Base.metadata.create_all)
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        monday = (now - timedelta(days=now.weekday())).replace(hour=9, minute=0, second=0, microsecond=0)
        async with AsyncSessionLocal() as db:
            db.add(Inbox(id=1, email="sender" + chr(64) + "example.invalid", provider="smtp",
                         max_emails_per_day=2, wait_minutes_between=9, max_jitter_seconds=0))
            for cid in (1, 2):
                db.add(Campaign(id=cid, name=f"synthetic-{cid}", paused=cid == 1,
                                sending_days=[0, 1, 2, 3, 4], timezone="UTC"))
            await db.flush()
            for cid in (1, 2):
                db.add(CampaignInbox(campaign_id=cid, inbox_id=1, position=0))
                for index in (0, 1):
                    db.add(Sequence(campaign_id=cid, position=index, subject="subject",
                                    body="synthetic", wait_days_after_previous=5 if index else 0))
            for lid in range(1, 6):
                db.add(Lead(id=lid, email=f"recipient-{lid}" + chr(64) + "example.invalid",
                            email_verification_status="valid"))
            await db.flush()
            for lid in range(1, 6):
                db.add(CampaignLead(id=lid, lead_id=lid, campaign_id=1 if lid <= 3 else 2,
                                    enrollment_status="completed" if lid == 3 else "contacted"))
            await db.flush()
            for lid in range(1, 6):
                db.add(EmailLog(lead_id=lid, campaign_id=1 if lid <= 3 else 2, inbox_id=1,
                                sequence_index=0, sent_at=monday, subject="frozen",
                                body="immutable receipt", delivery_state="sent"))
            db.add(EmailLog(lead_id=3, campaign_id=1, inbox_id=1, sequence_index=1,
                            sent_at=monday, subject="completed", body="immutable", delivery_state="sent"))
            for pos, lid in enumerate((4, 5), 1):
                db.add(QueueSlot(campaign_lead_id=lid, inbox_id=1, sequence_index=1,
                                 scheduled_date=monday + timedelta(days=7, minutes=(pos - 1) * 9),
                                 position_in_day=pos))
            await db.commit()
        app = FastAPI()
        app.include_router(router)
        self.client = httpx.AsyncClient(transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
                                        base_url="http://isolated.invalid")

    async def asyncTearDown(self) -> None:
        await self.client.aclose()
        await engine.dispose()

    async def snapshot(self) -> tuple[bool, list[tuple[object, ...]], list[tuple[object, ...]]]:
        async with AsyncSessionLocal() as db:
            campaign = await db.get(Campaign, 1)
            assert campaign is not None
            queue = await db.execute(select(QueueSlot.__table__).order_by(QueueSlot.id))
            receipts = await db.execute(select(EmailLog.__table__).order_by(EmailLog.id))
            return bool(campaign.paused), [tuple(r) for r in queue], [tuple(r) for r in receipts]

    async def preview(self) -> dict[str, JsonValue]:
        response = await self.client.get("/api/campaigns/1/queue-recovery")
        self.assertEqual(response.status_code, 200, response.text)
        return TypeAdapter(dict[str, JsonValue]).validate_json(response.content)

    async def apply(self, preview: dict[str, JsonValue]) -> httpx.Response:
        return await self.client.post("/api/campaigns/1/queue-recovery", json={
            "state_sha256": preview["state_sha256"],
            "campaign_lead_ids": preview["campaign_lead_ids"],
            "dispatch_not_before": (datetime.now(timezone.utc) + timedelta(minutes=20)).isoformat(),
        })

    async def test_resume_preserves_other_queue_and_all_receipts(self) -> None:
        before = await self.snapshot()
        preview = await self.preview()
        self.assertEqual(preview["campaign_lead_ids"], [1, 2])
        self.assertEqual(await self.snapshot(), before, "preview must be read-only")
        response = await self.apply(preview)
        self.assertEqual(response.status_code, 200, response.text)
        after = await self.snapshot()
        self.assertFalse(after[0])
        self.assertEqual([r for r in after[1] if r[1] in (4, 5)], before[1])
        self.assertEqual(after[2], before[2])
        self.assertEqual(sorted((r[1], r[3]) for r in after[1] if r[1] in (1, 2, 3)), [(1, 1), (2, 1)])
        self.assertEqual((await self.apply(preview)).status_code, 409, "an unknown apply must not replay")

    async def test_changed_and_ineligible_inputs_remain_paused(self) -> None:
        preview = await self.preview()
        async with AsyncSessionLocal() as db:
            lead = await db.get(Lead, 1)
            assert lead is not None
            lead.status = "suppressed"
            await db.commit()
        before = await self.snapshot()
        self.assertEqual((await self.apply(preview)).status_code, 409)
        self.assertEqual(await self.snapshot(), before)

    async def test_sender_identity_drift_refuses(self) -> None:
        for field in ("email", "display_name"):
            with self.subTest(field=field):
                preview = await self.preview()
                async with AsyncSessionLocal() as db:
                    inbox = await db.get(Inbox, 1)
                    assert inbox is not None
                    setattr(inbox, field, "changed-identity" + chr(64) + "example.invalid")
                    await db.commit()
                before = await self.snapshot()
                response = await self.apply(preview)
                self.assertEqual(response.status_code, 409, response.text)
                self.assertIn("Scheduling state changed", response.text)
                self.assertEqual(await self.snapshot(), before)

    async def test_malformed_requests_and_changed_order_refuse(self) -> None:
        preview = await self.preview()
        before = await self.snapshot()
        for override, status in (
            ({"dispatch_not_before": "not-a-time"}, 422),
            ({"dispatch_not_before": 2000000000}, 422),
            ({"dispatch_not_before": "2000000000"}, 422),
            ({"dispatch_not_before": "2030-01-01T09:00:00"}, 422),
            ({"dispatch_not_before": datetime.now(timezone.utc).isoformat()}, 422),
            ({"dispatch_not_before": (datetime.now(timezone.utc) + timedelta(days=30)).isoformat()}, 409),
            ({"state_sha256": "not-a-hash"}, 422),
            ({"campaign_lead_ids": []}, 422),
            ({"campaign_lead_ids": ["1", 2]}, 422),
            ({"campaign_lead_ids": [1, 1]}, 409),
            ({"campaign_lead_ids": [2, 1]}, 409),
            ({"campaign_lead_ids": [1]}, 409),
            ({"global_fallback": True}, 422),
        ):
            with self.subTest(override=override):
                response = await self.client.post("/api/campaigns/1/queue-recovery", json={
                    **preview, "dispatch_not_before": (datetime.now(timezone.utc) + timedelta(minutes=20)).isoformat(),
                    **override,
                })
                self.assertEqual(response.status_code, status, response.text)
                self.assertEqual(await self.snapshot(), before)

    async def test_committed_delivery_claim_remains_held(self) -> None:
        preview = await self.preview()
        async with AsyncSessionLocal() as db:
            receipt = await db.scalar(select(EmailLog).where(EmailLog.campaign_id == 1).limit(1))
            assert receipt is not None
            receipt.delivery_state = "sending"
            await db.commit()
        before = await self.snapshot()
        self.assertEqual((await self.apply(preview)).status_code, 409)
        self.assertEqual(await self.snapshot(), before)

    async def test_active_dispatch_reader_refuses_without_mutation(self) -> None:
        preview = await self.preview()
        before = await self.snapshot()
        async with AsyncSessionLocal() as dispatch:
            # The native dispatcher's initial read retains ACCESS SHARE until
            # its pre-network commit; recovery must refuse throughout that read.
            await dispatch.execute(select(QueueSlot, CampaignLead, Campaign, Lead, Sequence, Inbox)
                .join(CampaignLead, QueueSlot.campaign_lead_id == CampaignLead.id)
                .join(Campaign, CampaignLead.campaign_id == Campaign.id)
                .join(Lead, CampaignLead.lead_id == Lead.id)
                .join(Sequence, (Sequence.campaign_id == Campaign.id)
                      & (Sequence.position == QueueSlot.sequence_index))
                .join(Inbox, QueueSlot.inbox_id == Inbox.id).limit(1))
            self.assertEqual((await self.apply(preview)).status_code, 409)
            await dispatch.rollback()
        self.assertEqual(await self.snapshot(), before)

    async def test_busy_global_recalculation_refuses_without_mutation(self) -> None:
        from app.routers.schedule import recalculate_all_campaigns
        preview = await self.preview()
        before = await self.snapshot()
        async with AsyncSessionLocal() as competing:
            await recalculate_all_campaigns(competing)
            # Native clear_queue commits before its rebuild. Bind the refusal
            # assertion to that operation's actual committed state, not to an
            # assumed rollback of another transaction's already committed work.
            committed_before_recovery = await self.snapshot()
            self.assertEqual(committed_before_recovery[0], before[0])
            self.assertEqual(committed_before_recovery[2], before[2])
            response = await self.apply(preview)
            self.assertEqual(response.status_code, 409, response.text)
            self.assertIn("Scheduling is busy", response.text)
            await competing.rollback()
        self.assertEqual(await self.snapshot(), committed_before_recovery)

    async def test_failure_after_reservation_rolls_back_pause_and_queue(self) -> None:
        from app.queue_logic import recalculate_queue_after_sequence_change_for_leads
        from sqlalchemy.ext.asyncio import AsyncSession
        preview = await self.preview()
        before = await self.snapshot()

        async def fail_after_reservation(db: AsyncSession, identifiers: list[int]) -> None:
            await recalculate_queue_after_sequence_change_for_leads(db, identifiers)
            raise RuntimeError("synthetic failure after queue writes")

        with patch("app.routers.campaign_queue_recovery.recalculate_queue_after_sequence_change_for_leads",
                   fail_after_reservation):
            self.assertEqual((await self.apply(preview)).status_code, 500)
        self.assertEqual(await self.snapshot(), before)


if __name__ == "__main__":
    unittest.main()
