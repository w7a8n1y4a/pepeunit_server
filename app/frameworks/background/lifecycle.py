import asyncio
import logging
from collections.abc import Callable
from contextlib import suppress
from datetime import UTC, datetime, timedelta

from aiogram.exceptions import TelegramAPIError, TelegramRetryAfter
from clickhouse_migrations.clickhouse_cluster import ClickhouseCluster
from fastapi import FastAPI

from app.entities.identity.agent import AgentBackend
from app.entities.instances.enums import TelegramBotMode
from app.frameworks.background.datapipe_process import DataPipeProcess
from app.frameworks.background.file_lock import ProcessFileLock
from app.frameworks.background.locks import FileLock
from app.frameworks.composition.agent_tokens import ConfiguredAgentTokens
from app.frameworks.emqx.management import ControlEmqx
from app.frameworks.settings.environment import runtime, settings
from app.frameworks.telegram.bot import TelegramBot
from app.interface_adapters.inbound.scope import UseCaseProvider
from app.interface_adapters.inbound.telegram.dispatcher import (
    TelegramDispatcher,
)
from app.interface_adapters.outbound.monitoring.logporter import (
    LogporterRepository,
)
from app.interface_adapters.outbound.mqtt.publisher import MqttManager
from app.interface_adapters.outbound.notifications.delivery import (
    TelegramAlertQueue,
)
from app.use_cases.devices.firmware.batch import UpdateUnitFleet
from app.use_cases.federation.collection.retention import RemoveStalePeers
from app.use_cases.federation.collection.worker import CollectFederation
from app.use_cases.instances.monitoring.history import CollectInstanceResources
from app.use_cases.instances.publication.snapshot import PublishInstance
from app.use_cases.notifications.delivery.reports import (
    GenerateScheduledNotifications,
)
from app.use_cases.notifications.delivery.retention import (
    DeleteExpiredDataPipeAlerts,
)
from app.use_cases.notifications.delivery.worker import (
    DeliverPendingNotifications,
)
from app.use_cases.operations.tasks.lifecycle import RecordInstanceStarted
from app.use_cases.repositories.synchronization.fleet import (
    SynchronizeRepositoryFleet,
)


class Lifecycle:
    NOTIFICATION_POLL_SECONDS = 5
    DATA_PIPE_ALERT_CLEANUP_MINUTE = 15
    TELEGRAM_RETRY_SECONDS = 5
    TELEGRAM_WEBHOOK_CHECK_SECONDS = 60

    def __init__(
        self,
        composition: UseCaseProvider,
        app: FastAPI,
        mqtt: MqttManager,
        bot: TelegramBot | None,
        dp: TelegramDispatcher | None,
        telegram_alerts: TelegramAlertQueue,
        configure_grafana: Callable[[], None],
    ) -> None:
        self.composition = composition
        self.app = app
        self.telegram_alerts = telegram_alerts
        self.configure_grafana = configure_grafana
        self.mqtt = mqtt
        self.bot = bot
        self.dp = dp
        self.data_pipe = DataPipeProcess()
        self._init_lock = None
        self._bot_tasks: list[asyncio.Task] = []
        self._instance_tasks: list[asyncio.Task] = []
        self._singleton_tasks: list[asyncio.Task] = []

    async def start(self) -> None:
        self._init_lock = ProcessFileLock.acquire(FileLock.INIT)
        if self._init_lock:
            await self.start_once()
        ProcessFileLock.wait_until_released(FileLock.MQTT_RUN)
        await self.start_every_worker()
        await self.start_telegram_alert_queue()
        if self._init_lock is not None:
            self.data_pipe.start()
        self.start_singleton()

    async def stop(self) -> None:
        try:
            if self._init_lock is not None:
                await asyncio.to_thread(self.data_pipe.stop)
            await self.cancel_tasks(self._bot_tasks, "Telegram bot")
            await self.cancel_tasks(self._instance_tasks, "instance")
            await self.cancel_tasks(self._singleton_tasks, "singleton")
            if self.dp is not None:
                await self.dp.fsm.close()
            if self.bot is not None:
                await self.bot.session.close()
        finally:
            try:
                await asyncio.to_thread(self.mqtt.stop)
            finally:
                self.release_locks()

    def release_locks(self) -> None:
        if self._init_lock is not None:
            self._init_lock.close()
            self._init_lock = None

    async def start_once(self) -> None:
        mqtt_run_lock = ProcessFileLock.acquire(FileLock.MQTT_RUN)
        await self.init_clickhouse()
        await ControlEmqx().init()
        if runtime.get().pu_ff_grafana_integration_enable:
            asyncio.get_running_loop().run_in_executor(
                None, self.configure_grafana
            )
        self.start_telegram_bot()
        self.sync_local_repository()
        mqtt_run_lock.close()
        self.mark_instance_started()
        self.print_banner()

    async def start_every_worker(self) -> None:
        self.mqtt.start()
        with self.composition.open() as scope:
            scope.resolve(PublishInstance).execute()
        self._instance_tasks.append(
            asyncio.create_task(
                self.run_instance_cache_loop(), name="run_instance_cache"
            )
        )

    def start_singleton(self) -> None:
        if runtime.get().pu_ff_federation_enable:
            self._singleton_tasks.append(
                asyncio.create_task(
                    self.run_instance_collection_loop(),
                    name="run_instance_collection",
                )
            )
        self._singleton_tasks.append(
            asyncio.create_task(
                self.run_locked_hourly(
                    FileLock.UPDATE_REPOS, 0, self.update_repositories
                ),
                name="automatic_update_repositories",
            )
        )
        self._singleton_tasks.append(
            asyncio.create_task(
                self.run_locked_hourly(
                    FileLock.UPDATE_REPO, 30, self.update_repo
                ),
                name="automatic_update_repo",
            )
        )
        self._singleton_tasks.append(
            asyncio.create_task(
                self.run_instance_resources(), name="instance_resources"
            )
        )
        self._singleton_tasks.append(
            asyncio.create_task(
                self.run_locked_hourly(
                    FileLock.DATA_PIPE_ALERT_CLEANUP,
                    self.DATA_PIPE_ALERT_CLEANUP_MINUTE,
                    self.cleanup_data_pipe_alerts,
                ),
                name="data_pipe_alert_cleanup",
            )
        )
        if runtime.get().pu_ff_notification_enable:
            self._singleton_tasks.append(
                asyncio.create_task(
                    self.run_scheduled_notifications(),
                    name="scheduled_notifications",
                )
            )
            self._singleton_tasks.append(
                asyncio.create_task(
                    self.run_notifications(), name="notifications"
                )
            )

    async def init_clickhouse(self) -> None:
        clickhouse_cluster = ClickhouseCluster(
            settings.pu_clickhouse_connection.host,
            settings.pu_clickhouse_connection.user,
            settings.pu_clickhouse_connection.password,
        )
        clickhouse_cluster.migrate(
            settings.pu_clickhouse_connection.database,
            "./clickhouse/migrations",
            cluster_name=None,
            create_db_if_no_exists=True,
            multi_statement=True,
        )

    def sync_local_repository(self) -> None:
        with self.composition.open(
            ConfiguredAgentTokens().issue(
                AgentBackend(name=settings.pu_domain)
            )
        ) as scope:
            scope.resolve(SynchronizeRepositoryFleet).execute()

    def start_telegram_bot(self) -> None:
        if (
            not runtime.get().pu_ff_telegram_bot_enable
            or self.bot is None
            or self.dp is None
        ):
            return
        self._bot_tasks.append(
            asyncio.create_task(
                self.run_telegram_bot(self.bot, self.dp), name="telegram_bot"
            )
        )

    async def run_telegram_bot(
        self, bot: TelegramBot, dp: TelegramDispatcher
    ) -> None:
        await dp.menu.set_default_commands()
        if runtime.get().pu_telegram_bot_mode == TelegramBotMode.WEBHOOK:
            await self.run_telegram_webhook(bot, dp)
            return
        while True:
            try:
                await bot.delete_webhook()
                break
            except TelegramRetryAfter as error:
                await asyncio.sleep(error.retry_after)
            except TelegramAPIError as error:
                logging.warning(
                    "Could not switch Telegram to polling: %s", error
                )
                await asyncio.sleep(self.TELEGRAM_RETRY_SECONDS)
        await dp.start_polling(
            bot, handle_signals=False, close_bot_session=False
        )

    async def run_telegram_webhook(
        self, bot: TelegramBot, dp: TelegramDispatcher
    ) -> None:
        url = f"{settings.pu_link_prefix_and_v1}/bot"
        updates = dp.resolve_used_update_types()
        registered = False
        while True:
            try:
                current = await bot.get_webhook_info()
                if (
                    not registered
                    or current.url != url
                    or set(current.allowed_updates or []) != set(updates)
                ):
                    registered = await bot.set_webhook(
                        url=url,
                        secret_token=bot.webhook_secret,
                        allowed_updates=updates,
                        drop_pending_updates=bool(
                            current.url and current.url != url
                        ),
                    )
            except TelegramRetryAfter as error:
                await asyncio.sleep(error.retry_after)
                continue
            except TelegramAPIError as error:
                logging.warning(
                    "Telegram webhook registration failed: %s", error
                )
                await asyncio.sleep(self.TELEGRAM_RETRY_SECONDS)
                continue
            await asyncio.sleep(self.TELEGRAM_WEBHOOK_CHECK_SECONDS)

    async def run_instance_cache_loop(self) -> None:
        while True:
            await asyncio.sleep(60)
            try:
                with self.composition.open() as scope:
                    scope.resolve(PublishInstance).execute()
            except Exception:
                logging.exception("Instance cache refresh failed")

    async def run_instance_collection_loop(self) -> None:
        while True:
            await asyncio.sleep(self.seconds_until(minute=0))
            if not runtime.get().pu_ff_federation_enable:
                continue
            lock = ProcessFileLock.acquire(FileLock.COLLECT_PEERS)
            if lock is None:
                continue
            try:
                with self.composition.open() as scope:
                    await scope.resolve(CollectFederation).execute(
                        CollectFederation.COLLECT_ALL_MAX_DELAY
                    )
                with self.composition.open() as scope:
                    await scope.resolve(RemoveStalePeers).execute()
                    scope.resolve(PublishInstance).execute()
            except Exception:
                logging.exception("Scheduled peer collection failed")
            finally:
                lock.close()

    async def run_locked_hourly(
        self, lock: FileLock, minute: int, work: Callable[[], None]
    ) -> None:
        while True:
            await asyncio.sleep(self.seconds_until(minute=minute))
            lock_fd = ProcessFileLock.acquire(lock)
            await asyncio.sleep(10)
            if lock_fd:
                logging.info("Run hourly job %s", lock)
                try:
                    await asyncio.to_thread(work)
                except Exception:
                    logging.exception("Hourly job %s failed", lock)
                finally:
                    lock_fd.close()
            else:
                logging.info("Skip hourly job %s without lock", lock)

    def update_repositories(self) -> None:
        with self.composition.open() as scope:
            scope.resolve(UpdateUnitFleet).execute()

    def update_repo(self) -> None:
        with self.composition.open() as scope:
            scope.resolve(SynchronizeRepositoryFleet).execute(True)

    def cleanup_data_pipe_alerts(self) -> None:
        with self.composition.open() as scope:
            deleted = scope.resolve(DeleteExpiredDataPipeAlerts).execute()
        if deleted:
            logging.info("Deleted %s expired DataPipe alerts", deleted)

    async def start_telegram_alert_queue(self) -> None:
        if (
            not runtime.get().pu_ff_notification_enable
            or not runtime.get().pu_ff_telegram_bot_enable
            or (not self.bot)
        ):
            return
        task = asyncio.create_task(
            self.telegram_alerts.run(self.bot),
            name="telegram_alert_queue",
        )
        self._singleton_tasks.append(task)
        await self.telegram_alerts.ready.wait()

    async def run_instance_resources(self) -> None:
        logporter = LogporterRepository(
            settings.pu_logporter_url, runtime.http_timeout
        )
        lock = None
        try:
            while True:
                await asyncio.sleep(self.seconds_until_next_minute())
                if lock is None:
                    lock = ProcessFileLock.acquire(FileLock.INSTANCE_RESOURCES)
                    if lock is None:
                        continue
                work = asyncio.create_task(
                    asyncio.to_thread(
                        self.collect_instance_resources, logporter
                    )
                )
                try:
                    await asyncio.shield(work)
                except asyncio.CancelledError:
                    with suppress(Exception):
                        await work
                    raise
                except Exception:
                    logging.exception("Instance resource sample failed")
        finally:
            if lock is not None:
                lock.close()

    def collect_instance_resources(
        self, logporter: LogporterRepository
    ) -> None:
        with self.composition.open() as scope:
            scope.resolve(CollectInstanceResources).execute(logporter)

    async def run_scheduled_notifications(self) -> None:
        while True:
            await asyncio.sleep(self.seconds_until_next_minute())
            if not runtime.get().pu_ff_notification_enable:
                continue
            lock = ProcessFileLock.acquire(FileLock.NOTIFICATION_SCHEDULE)
            if lock is None:
                continue
            try:
                await asyncio.to_thread(self.generate_scheduled)
            except Exception:
                logging.exception("Scheduled notifications failed")
            finally:
                lock.close()

    def generate_scheduled(self) -> None:
        with self.composition.open() as scope:
            scope.resolve(GenerateScheduledNotifications).execute()

    async def run_notifications(self) -> None:
        while True:
            if not runtime.get().pu_ff_notification_enable:
                await asyncio.sleep(self.NOTIFICATION_POLL_SECONDS)
                continue
            lock = ProcessFileLock.acquire(FileLock.NOTIFICATION_PROCESS)
            if lock is None:
                await asyncio.sleep(self.NOTIFICATION_POLL_SECONDS)
                continue
            try:
                await self.process_notifications()
            except asyncio.CancelledError:
                raise
            except Exception:
                logging.exception("Notification processing failed")
                await asyncio.sleep(self.NOTIFICATION_POLL_SECONDS)
            finally:
                lock.close()

    async def process_notifications(self) -> None:
        while True:
            with self.composition.open() as scope:
                handled = await scope.resolve(
                    DeliverPendingNotifications
                ).execute()
            if handled < runtime.get().pu_notification_data_pipe_alert_batch:
                await asyncio.sleep(self.NOTIFICATION_POLL_SECONDS)

    def mark_instance_started(self) -> None:
        with self.composition.open() as scope:
            scope.resolve(RecordInstanceStarted).execute()

    def seconds_until_next_minute(self) -> float:
        now = datetime.now(UTC)
        next_run = (now + timedelta(minutes=1)).replace(
            second=0, microsecond=0
        )
        return (next_run - now).total_seconds()

    def seconds_until(self, *, minute: int) -> float:
        now = datetime.now(UTC)
        next_run = now.replace(minute=minute, second=0, microsecond=0)
        if next_run <= now:
            next_run += timedelta(hours=1)
        return (next_run - now).total_seconds()

    async def cancel_tasks(
        self, tasks: list[asyncio.Task], label: str
    ) -> None:
        if tasks:
            logging.info(f"Stopping {label} tasks...")
        for task in tasks:
            if not task.done():
                task.cancel()
                with suppress(asyncio.CancelledError):
                    await task
        tasks.clear()

    @staticmethod
    def print_banner() -> None:
        print(
            f"\n\n                                 ........:\n                                :......::-\n                                 .....::.:\n                                 .....::.-\n                            :.........::.-****\n                          :........::::--==++###%\n                        :::-++*++=======++*#@@%%-::\n                      ....:-=---==++******###%%*-...:\n                    :....:--===++=*=+**%@@%@%%%%*+:..:\n                  :....::=====+====+==*##%@%%%#*##+=...:\n                -...........:-===++*=++**#%*:....::---...:\n               :......-..:*##%%*+++===+#*-.:-..+#%%%#*+:...:\n             :......=..++*##%%%%#**++--=..-.--*##%%*%@#+=....-\n            :..:-:.+-+=+#%%***+#@#*=---..+:=**+%@%%*%@@*+=-...:\n           =--===-.%%=#*#%-.=:+@@%**==-::%%#==#@@#%@@+@%**+=:::\n           =-=====.+@%%+@@%:.-#@@##***+-:%@%*%@%@%%=%@@#++::-::\n           =--====-.#@@*@+@@*@@@#***#**#-:%@*%%+@=@*@@#*==-..::\n           ==+*=+++=::#@@@@@@@########*#%==+%@@@@@@@#**++++*+::-\n           *@*+++++++++****#####%##%###%#%%%%#########*##+==*#--\n           -*@%**==+=+*#=+**###%%%%####%%##%%%%%%%#%%%#####@@%=+\n        :::-=--+%%@*##*.-.*#####%%%########%%%%%%%###%%@@%*++=+****\n        ....:---------==***#%%%%%*%#%%#%%%%%%%%%#*++=====+**#######%\n        ....:-:::-=====-----------------------===+++***+++*#%@@%###%\n        :--=:=++++====---::::---------===========++*##%@@@@@@@@@@@@@\n           =--+*++++***+=+*****###########%%%%%%%%%#%%%#@@@@@@@@\n             +==++++**+...:*=+=*=+==*++##++=+++#%-:-*%#%@@@@@@\n                %#*****#####*##*-+-=*==#--+#**%*%%%%@@@@@@@\n                  *##%@@@@@@@%%%%%%%%%%%%%%@@@@@@@@@@@@@@\n                  *###%%@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@\n                      %%@@@@@@@@@@@@@@@@@@@@@@@@@@@@\n                   _____                            _ _\n                  |  __ \\                          (_) |\n                  | |__) |__ _ __   ___ _   _ _ __  _| |_\n                  |  ___/ _ \\ '_ \\ / _ \\ | | | '_ \\| | __|\n                  | |  |  __/ |_) |  __/ |_| | | | | | |_\n                  |_|   \\___| .__/ \\___|\\__,_|_| |_|_|\\__|\n                            | |\n                            |_|\n\n           v{settings.version} - {settings.license}\n           Federated IoT Platform\n           Front: {settings.pu_link}\n           REST:  {settings.pu_link_prefix}/docs\n           TG:    {runtime.get().pu_telegram_bot_link}\n           Docs:  https://pepeunit.com\n                  "
        )
