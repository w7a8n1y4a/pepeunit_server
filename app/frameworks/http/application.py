import logging
import shutil
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Annotated

from aiogram import types
from fastapi import FastAPI, Header, HTTPException, status
from prometheus_fastapi_instrumentator import Instrumentator
from starlette.types import ASGIApp, Receive, Scope, Send

from app.entities.instances.enums import TelegramBotMode
from app.frameworks.background.lifecycle import Lifecycle
from app.frameworks.composition.application import ApplicationComposition
from app.frameworks.http.logging import ServerLogging
from app.frameworks.settings.environment import (
    BackendLogLevel,
    runtime,
    settings,
)
from app.frameworks.telegram.bot import TelegramBot
from app.interface_adapters.inbound.http.errors import HttpErrorPresenter
from app.interface_adapters.inbound.http.sessions import GrafanaSessionCookie
from app.interface_adapters.inbound.http.v1.endpoints import api_router
from app.interface_adapters.inbound.mqtt.authorization import (
    MqttTopicAuthorization,
)
from app.interface_adapters.inbound.telegram.dispatcher import (
    TelegramDispatcher,
)
from app.interface_adapters.inbound.telegram.shared.presentation import (
    TelegramPresentation,
)
from app.use_cases.shared.errors import ApplicationError


class ApplicationErrorMiddleware:
    """Catch domain errors without running the app in a side task.

    BaseHTTPMiddleware executes the request in another task group. That
    task can close the database session while a worker thread is still
    inside libpq. This middleware stays on the request task, so session
    cleanup runs only after that work has returned.
    """

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(
        self, scope: Scope, receive: Receive, send: Send
    ) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        try:
            await self.app(scope, receive, send)
        except ApplicationError as error:
            await HttpErrorPresenter.response(error)(scope, receive, send)


class HttpApplication:
    def __init__(self) -> None:
        self.composition = ApplicationComposition()
        self.bot = TelegramBot.from_settings()
        self.dispatcher = (
            TelegramDispatcher.with_redis(
                self.composition,
                self.bot,
                TelegramPresentation(
                    configuration=runtime,
                    version=settings.version,
                    frontend=settings.pu_link,
                    swagger=f"{settings.pu_link_prefix}/docs",
                    grafana=f"{settings.pu_link}/grafana/",
                ),
                settings.pu_redis_url,
            )
            if self.bot is not None
            else None
        )

    def build(self) -> FastAPI:
        ServerLogging.apply_instance_settings()
        instance = runtime.get()
        if instance.pu_ff_prometheus_enable:
            directory = Path(settings.pu_prometheus_multiproc_dir)
            shutil.rmtree(directory, ignore_errors=True)
            directory.mkdir(parents=True, exist_ok=True)

        api_prefix = f"{settings.pu_app_prefix}{settings.pu_api_v1_prefix}"
        application = FastAPI(
            title=settings.project_name,
            version=settings.version,
            openapi_url=f"{api_prefix}/openapi.json",
            docs_url=f"{settings.pu_app_prefix}/docs",
            debug=instance.pu_instance_log_min_level == BackendLogLevel.DEBUG,
            lifespan=self.lifespan,
        )
        application.state.use_cases = self.composition
        application.state.instance_configuration = runtime
        application.state.grafana_session_cookie = GrafanaSessionCookie(
            path=f"{api_prefix}/grafana/oidc/authorize",
            secure=settings.pu_secure,
        )
        application.state.mqtt_topic_authorization = MqttTopicAuthorization(
            self.composition
        )
        application.add_middleware(ApplicationErrorMiddleware)
        application.include_router(api_router, prefix=api_prefix)
        if self.dispatcher is not None:
            application.state.telegram_menu = self.dispatcher.menu
            application.add_api_route(
                f"{api_prefix}/bot",
                self.bot_webhook,
                methods=["POST"],
                status_code=status.HTTP_204_NO_CONTENT,
            )
        if instance.pu_ff_prometheus_enable:
            Instrumentator().instrument(application).expose(
                application, endpoint=f"{settings.pu_app_prefix}/metrics"
            )
        return application

    @asynccontextmanager
    async def lifespan(self, application: FastAPI) -> AsyncIterator[None]:
        startup = Lifecycle(
            self.composition,
            application,
            self.composition.processes.mqtt,
            self.bot,
            self.dispatcher,
            self.composition.processes.telegram_alerts,
            self.composition.grafana().configure_admin_dashboard_permissions,
        )
        try:
            await startup.start()
            yield
        finally:
            await startup.stop()

    async def bot_webhook(
        self,
        update: types.Update,
        secret_token: Annotated[
            str | None, Header(alias="X-Telegram-Bot-Api-Secret-Token")
        ] = None,
    ) -> None:
        if self.bot is None or not self.bot.accepts_webhook(secret_token):
            msg = "Invalid Telegram webhook token"
            raise HTTPException(status.HTTP_403_FORBIDDEN, msg)
        instance = runtime.get()
        if (
            self.dispatcher is None
            or not instance.pu_ff_telegram_bot_enable
            or instance.pu_telegram_bot_mode != TelegramBotMode.WEBHOOK
        ):
            return
        try:
            await self.dispatcher.feed_update(bot=self.bot, update=update)
        except Exception:
            logging.exception(
                "Could not process Telegram webhook update %s",
                update.update_id,
            )


app = HttpApplication().build()
