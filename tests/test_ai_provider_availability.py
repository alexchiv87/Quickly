"""AI settings contract against an isolated database, without app lifespan."""
from __future__ import annotations

import io
import unittest
from collections.abc import AsyncIterator
from contextlib import redirect_stdout
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import httpx
from fastapi import FastAPI
from pydantic import JsonValue, TypeAdapter
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app import ai_classifier
from app.database import get_db
from app.models import AppSetting
from app.routers.settings import router


class AiProviderAvailabilityTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.engine = create_async_engine("sqlite+aiosqlite:///:memory:")
        async with self.engine.begin() as connection:
            await connection.run_sync(AppSetting.__table__.create)
        self.sessions = async_sessionmaker(self.engine, expire_on_commit=False)

        async def isolated_db() -> AsyncIterator[AsyncSession]:
            async with self.sessions() as db:
                yield db

        app = FastAPI()
        app.include_router(router)
        app.dependency_overrides[get_db] = isolated_db
        self.client = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://isolated.invalid"
        )

    async def asyncTearDown(self) -> None:
        await self.client.aclose()
        await self.engine.dispose()

    async def configure_watsonx(self) -> None:
        async with self.sessions() as db:
            for key, value in {
                "provider": "watsonx", "model": "synthetic-model",
                "api_key": "synthetic-provider-key", "enabled": "true",
                "connection_tested": "true",
            }.items():
                db.add(AppSetting(key=f"ai_reply_classifier_{key}", value=value))
            await db.commit()

    async def snapshot(self) -> dict[str, str]:
        async with self.sessions() as db:
            result = await db.execute(select(AppSetting))
            return {row.key: row.value for row in result.scalars()}

    def response_data(self, response: httpx.Response) -> dict[str, JsonValue]:
        self.assertEqual(response.status_code, 200, response.text)
        return TypeAdapter(dict[str, JsonValue]).validate_json(response.content)

    async def test_unavailable_provider_is_explicit_and_refuses_calls(self) -> None:
        await self.configure_watsonx()
        before = await self.snapshot()
        completion = AsyncMock(side_effect=AssertionError("Unavailable provider reached SDK"))
        models = AsyncMock(side_effect=AssertionError("Unavailable provider reached SDK"))
        with patch.object(ai_classifier, "acompletion", completion), \
                patch.object(ai_classifier, "alist_models", models), \
                patch("app.webhooks.fire_webhook_event", new=AsyncMock()):
            with self.subTest(boundary="catalogue"):
                data = self.response_data(await self.client.get("/api/settings/ai/providers"))
                options = data["providers"]
                assert isinstance(options, list)
                option = next(p for p in options if isinstance(p, dict) and p.get("value") == "watsonx")
                self.assertEqual(option["label"], "Watsonx")
                self.assertEqual(option.get("status"), "unavailable")
                self.assertIn("Watsonx", str(option.get("reason")))

            with self.subTest(boundary="models"):
                data = self.response_data(await self.client.get(
                    "/api/settings/ai/providers/watsonx/models", params={"api_key": "synthetic-key"}
                ))
                self.assertEqual(data["models"], [])
                self.assertIn("Watsonx is unavailable", str(data.get("error")))

            for payload in ({}, {"provider": "watsonx", "model": "synthetic-model",
                                   "api_key": "synthetic-key"},
                            {"provider": " WATSONX ", "model": "synthetic-model",
                             "api_key": "synthetic-key"}):
                with self.subTest(boundary="verify", payload_fields=sorted(payload)):
                    data = self.response_data(await self.client.post(
                        "/api/settings/ai/reply_classifier/verify", json=payload
                    ))
                    self.assertIs(data["ok"], False)
                    self.assertIn("Watsonx is unavailable", str(data.get("error")))

            with self.subTest(boundary="stored-enabled-classification"):
                async with self.sessions() as db:
                    self.assertFalse(await ai_classifier.is_feature_enabled(db, "reply_classifier"))
            with self.subTest(boundary="classification"):
                async with self.sessions() as db:
                    self.assertIsNone(await ai_classifier.classify_reply(db, "synthetic reply"))

            for save_payload in (
                {"enabled": True, "provider": "watsonx", "model": "synthetic-model"},
                {"enabled": False, "provider": "watsonx", "model": "changed-model"},
                {"enabled": False, "provider": "watsonx", "model": "synthetic-model",
                 "api_key": "replacement-key"},
            ):
                with self.subTest(boundary="save", payload_fields=sorted(save_payload)):
                    response = await self.client.post("/api/settings/ai/reply_classifier", json=save_payload)
                    self.assertEqual(response.status_code, 409, response.text)
                    self.assertIn("Watsonx is unavailable", response.text)

            with self.subTest(boundary="no-sdk-calls"):
                completion.assert_not_awaited()
                models.assert_not_awaited()
            with self.subTest(boundary="stored-configuration-preserved"):
                self.assertEqual(await self.snapshot(), before)
                data = self.response_data(await self.client.get("/api/settings/ai/reply_classifier"))
                self.assertEqual(data["provider"], "watsonx")
                self.assertEqual(data["model"], "synthetic-model")

    async def test_stored_unavailable_provider_can_be_disabled(self) -> None:
        await self.configure_watsonx()
        before = await self.snapshot()
        response = await self.client.post("/api/settings/ai/reply_classifier", json={
            "enabled": False, "provider": "watsonx", "model": "synthetic-model",
        })
        self.assertIs(self.response_data(response)["ok"], True)
        self.assertEqual(await self.snapshot(), {**before, "ai_reply_classifier_enabled": "false"})

    async def test_available_provider_can_be_verified_and_enabled_without_key_output(self) -> None:
        response = await self.client.post("/api/settings/ai/reply_classifier", json={
            "provider": "openai", "model": "synthetic-model", "api_key": "synthetic-provider-key",
        })
        self.assertIs(self.response_data(response)["ok"], True)
        reply = SimpleNamespace(choices=[SimpleNamespace(message=SimpleNamespace(content="Hello"))])
        output = io.StringIO()
        with patch.object(ai_classifier, "acompletion", new=AsyncMock(return_value=reply)), \
                redirect_stdout(output):
            response = await self.client.post("/api/settings/ai/reply_classifier/verify", json={})
        self.assertIs(self.response_data(response)["ok"], True)
        self.assertNotIn("synthetic-provider-key", output.getvalue())
        response = await self.client.post("/api/settings/ai/reply_classifier", json={
            "enabled": True, "provider": "openai", "model": "synthetic-model",
        })
        self.assertIs(self.response_data(response)["ok"], True)
        self.assertEqual((await self.snapshot())["ai_reply_classifier_enabled"], "true")
        with patch.object(ai_classifier, "alist_models", new=AsyncMock(return_value=[
            SimpleNamespace(id="synthetic-model", name="Synthetic model"),
        ])):
            response = await self.client.get("/api/settings/ai/providers/openai/models")
        self.assertEqual(self.response_data(response)["models"], [
            {"id": "synthetic-model", "name": "Synthetic model"},
        ])
