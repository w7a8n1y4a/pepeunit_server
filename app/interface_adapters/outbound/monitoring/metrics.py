import enum


class LogporterMetric(enum.StrEnum):
    CPU_CORES = "docker_cpu_total_number"
    CPU_SECONDS = "docker_cpu_usage_total"
    MEMORY_TOTAL = "docker_memory_total"
    MEMORY_USAGE = "docker_memory_usage"
    NETWORK_RECEIVED = "docker_network_received_bytes"
    NETWORK_TRANSMITTED = "docker_network_transmit_bytes"
