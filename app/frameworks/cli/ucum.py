import json
import sys

from pydantic import TypeAdapter

from app.interface_adapters.outbound.measurement.ucum import UCUMUnits


class UcumCli:
    def run(self) -> None:
        units = UCUMUnits()
        pairs = TypeAdapter(list[tuple[str, str]]).validate_json(
            sys.stdin.buffer.read()
        )
        result: list[tuple[str, str] | None] = []
        for source, target in pairs:
            conversion = units.conversion(source, target)
            result.append(
                (str(conversion.scale), str(conversion.offset))
                if conversion
                else None
            )
        json.dump(result, sys.stdout)


if __name__ == "__main__":
    UcumCli().run()
