import random

from locust import HttpUser, between, task

from app.entities.federation.enums import PeerTrustStatus
from app.frameworks.settings.environment import settings

REST_INSTANCES = (
    f"{settings.pu_app_prefix}{settings.pu_api_v1_prefix}/instances"
)
REST_PEERS = f"{settings.pu_app_prefix}{settings.pu_api_v1_prefix}/peers"
ERROR_CODES = (
    f"{settings.pu_app_prefix}{settings.pu_api_v1_prefix}/error_codes"
)

TRUST_STATUS_REST = [item.value for item in PeerTrustStatus]


def _random_pagination(max_page_size: int) -> dict:
    filters = {}
    if random.choice((True, False)):
        filters["offset"] = random.randint(0, 30)
    if random.choice((True, False)):
        filters["limit"] = random.randint(1, min(100, max_page_size))
    return filters


def random_rest_filters(max_page_size: int) -> dict:
    params = _random_pagination(max_page_size)
    if random.choice((True, False)):
        params["trust_status"] = random.sample(
            TRUST_STATUS_REST,
            k=random.randint(1, len(TRUST_STATUS_REST)),
        )
    return params


class InstanceBaseUser(HttpUser):
    abstract = True
    host = settings.pu_link
    wait_time = between(1, 1)


class InstanceRestUser(InstanceBaseUser):
    max_page_size = 1

    def on_start(self):
        self.current()

    @task
    def current(self):
        with self.client.get(
            f"{REST_INSTANCES}/current", catch_response=True
        ) as response:
            if response.status_code != 200:
                response.failure(f"status {response.status_code}")
                return
            try:
                self.max_page_size = response.json()["settings"][
                    "pu_instance_max_pagination_size"
                ]
                if self.max_page_size < 1:
                    msg = "Invalid instance pagination limit"
                    raise ValueError(msg)
            except TypeError, ValueError, KeyError:
                response.failure(
                    "Instance portrait has no valid pagination limit"
                )

    @task
    def peers(self):
        self.client.get(
            REST_PEERS,
            params=random_rest_filters(self.max_page_size),
            name=REST_PEERS,
        )

    @task
    def urls(self):
        self.client.get(
            f"{REST_PEERS}/urls",
            params=random_rest_filters(self.max_page_size),
            name=f"{REST_PEERS}/urls",
        )

    @task
    def repos(self):
        self.client.get(
            f"{REST_PEERS}/repos",
            params=random_rest_filters(self.max_page_size),
            name=f"{REST_PEERS}/repos",
        )

    @task
    def error_codes(self):
        with self.client.get(
            ERROR_CODES,
            name=ERROR_CODES,
            catch_response=True,
        ) as response:
            if response.status_code != 200:
                response.failure(f"status {response.status_code}")
            elif b"ACCESS_TOKEN_EXPIRED" not in response.content:
                response.failure("catalog has no error codes")
            else:
                response.success()
