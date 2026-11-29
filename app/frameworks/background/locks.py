import enum


class FileLock(str, enum.Enum):
    INIT = "tmp/init_lock.lock"
    MQTT_RUN = "tmp/mqtt_run_lock.lock"
    UPDATE_REPOS = "tmp/update_repos.lock"
    UPDATE_REPO = "tmp/update_repo.lock"
    COLLECT_PEERS = "tmp/collect_peers.lock"
    INSTANCE_RESOURCES = "tmp/instance_resources.lock"
    NOTIFICATION_SCHEDULE = "tmp/notification_schedule.lock"
    NOTIFICATION_PROCESS = "tmp/notification_process.lock"
    DATA_PIPE_ALERT_CLEANUP = "tmp/data_pipe_alert_cleanup.lock"
