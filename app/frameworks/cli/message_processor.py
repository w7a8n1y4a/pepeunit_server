import argparse
import sys

from app.frameworks.composition.message_processor import (
    MessageProcessorComposition,
)


class MessageProcessorCli:
    def run(self) -> None:
        parser = argparse.ArgumentParser()
        parser.add_argument("--manifests", action="store_true")
        options = parser.parse_args()
        protocol = MessageProcessorComposition.build()
        try:
            response = protocol.respond(
                sys.stdin.buffer.read(), manifests=options.manifests
            )
        except ValueError as error:
            raise SystemExit(str(error)) from error
        sys.stdout.write(response)


if __name__ == "__main__":
    MessageProcessorCli().run()
