import sys
from argparse import ArgumentParser

from app.frameworks.cli.api_e2e import ApiE2ERunner
from app.use_cases.shared.errors import ApplicationError


class ApiE2ECommand:
    def run(self, arguments: list[str]) -> int:
        parser = ArgumentParser(
            description="Run API E2E for the configured instance"
        )
        parser.add_argument("--wait", action="store_true")
        options, pytest_arguments = parser.parse_known_args(arguments)
        runner = ApiE2ERunner()
        try:
            if options.wait:
                runner.wait_for_api()
            status, _ = runner.run(arguments=pytest_arguments)
        except ApplicationError as error:
            sys.stderr.write(f"{error.raw_message}\n")
            return 1
        return status


if __name__ == "__main__":
    raise SystemExit(ApiE2ECommand().run(sys.argv[1:]))
