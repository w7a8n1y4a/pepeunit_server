import json
from dataclasses import asdict
from pathlib import Path
from tempfile import NamedTemporaryFile

from pydantic import ValidationError

from app.entities.shared.error_codes import ErrorCode
from app.entities.shared.identifiers import JsonPayload
from app.entities.shared.json_value import JsonValue
from app.entities.telemetry.data_pipe import (
    ActivePeriod,
    AlertsConfig,
    DataPipeConfig,
    DataPipeIssue,
    FiltersConfig,
    ProcessingPolicyConfig,
    TransformationConfig,
)
from app.entities.telemetry.data_pipe_contract import DataPipeStage
from app.interface_adapters.outbound.documents.yaml.base import (
    BaseYamlRepository,
    YamlDocumentLoader,
)
from app.interface_adapters.outbound.documents.yaml.schemas.data_pipe import (
    DataPipeConfig as DataPipeDocument,
)
from app.interface_adapters.shared.datetime_format import UtcDatetime
from app.use_cases.shared.document import DocumentError
from app.use_cases.shared.errors import DataPipeError
from app.use_cases.shared.validation.values import is_valid_json


class YamlDataPipeDocuments(BaseYamlRepository):
    def __init__(self, directory: Path) -> None:
        self.directory = directory

    def decode(self, content: bytes) -> DataPipeConfig | list[DataPipeIssue]:
        try:
            return self.validate_structure(self.read_yaml(content))
        except ValidationError as error:
            return self.validation_issues(error)

    @staticmethod
    def validation_issues(error: ValidationError) -> list[DataPipeIssue]:
        issues = []
        for item in error.errors(include_input=False):
            location = item["loc"]
            stage = (
                DataPipeStage[str(location[0]).upper()]
                if location
                else DataPipeStage.ALERTS
            )
            issues.append(
                DataPipeIssue(
                    stage=stage,
                    message=item["msg"],
                    error_code=ErrorCode.DATAPIPE_CONFIG_INVALID,
                )
            )
        return issues

    def read_yaml(self, content: bytes) -> object:
        try:
            return self.load_yaml(content, DataPipeDocument)
        except DocumentError as error:
            raise DataPipeError(
                error.issues[0].message, code=ErrorCode.DATAPIPE_CONFIG_INVALID
            ) from error

    def load(self, content: str) -> DataPipeConfig:
        data = is_valid_json(content, JsonPayload.DATA_PIPE_CONFIG)
        try:
            return self.validate_structure(data)
        except ValidationError as error:
            first = self.validation_issues(error)[0]
            raise DataPipeError(
                first.message, code=ErrorCode(first.error_code)
            ) from error

    @staticmethod
    def validate_structure(data: object) -> DataPipeConfig:
        if data is None:
            msg = "DataPipe is None"
            raise DataPipeError(msg, code=ErrorCode.DATAPIPE_IS_NONE)
        parsed = DataPipeDocument.model_validate(data)
        return DataPipeConfig(
            active_period=ActivePeriod(**parsed.active_period.model_dump()),
            filters=FiltersConfig(**parsed.filters.model_dump()),
            processing_policy=ProcessingPolicyConfig(
                **parsed.processing_policy.model_dump()
            ),
            transformations=(
                TransformationConfig(**parsed.transformations.model_dump())
                if parsed.transformations is not None
                else None
            ),
            alerts=(
                AlertsConfig(**parsed.alerts.model_dump())
                if parsed.alerts is not None
                else None
            ),
        )

    def dump(self, config: DataPipeConfig) -> str:
        return json.dumps(asdict(config), default=UtcDatetime.format_datetime)

    def export_yaml(self, content: str) -> str:
        data = self.without_null_values(
            is_valid_json(content, JsonPayload.DATA_PIPE_CONFIG)
        )
        with NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            suffix=".yml",
            prefix="data_pipe_",
            dir=self.directory,
            delete=False,
        ) as output:
            try:
                YamlDocumentLoader.write_document(data, output)
            except Exception:
                Path(output.name).unlink(missing_ok=True)
                raise
            return output.name

    @classmethod
    def without_null_values(cls, value: JsonValue) -> JsonValue:
        if isinstance(value, dict):
            return {
                key: cls.without_null_values(item)
                for key, item in value.items()
                if item is not None
            }
        if isinstance(value, list):
            return [
                cls.without_null_values(item)
                for item in value
                if item is not None
            ]
        return value
