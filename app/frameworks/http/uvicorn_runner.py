import uvicorn

from app.frameworks.background.restart import restart
from app.frameworks.background.watchdog import JobStopWatchdog
from app.frameworks.http.logging import ServerLogging
from app.frameworks.settings.environment import runtime


class UvicornRunner:
    GRACEFUL_SHUTDOWN_SECONDS = 2

    def run(self) -> None:
        restart.discard()
        runtime.invalidate()
        watchdog = JobStopWatchdog()
        watchdog.start()
        try:
            row = runtime.get()
            uvicorn.run(
                "app.frameworks.http.application:app",
                host="0.0.0.0",
                port=5291,
                workers=2,
                timeout_graceful_shutdown=self.GRACEFUL_SHUTDOWN_SECONDS,
                log_config=ServerLogging.build(
                    row.pu_instance_log_min_level,
                    row.pu_instance_log_format,
                ),
            )
        finally:
            watchdog.stop()
        if not restart.consume():
            return
        restart.reexec()


if __name__ == "__main__":
    UvicornRunner().run()
