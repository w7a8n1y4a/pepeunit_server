from app.frameworks.settings.environment import runtime, settings
from app.interface_adapters.outbound.security.agent_tokens import JwtTokens


class ConfiguredAgentTokens(JwtTokens):
    def __init__(self) -> None:
        super().__init__(
            settings.pu_secret_key,
            settings.pu_domain,
            self.token_seconds_from_runtime,
        )

    @staticmethod
    def token_seconds_from_runtime() -> int:
        return runtime.get().pu_instance_user_auth_token_expiration
