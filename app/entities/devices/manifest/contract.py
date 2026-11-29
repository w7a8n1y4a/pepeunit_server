import enum


class SchemaFileName(str, enum.Enum):
    DICTIONARY = "dictionary.yml"


class ManifestContractVersion(str, enum.Enum):
    V1 = "v1"


class UnitExecutionType(str, enum.Enum):
    INTERPRETED = "interpreted"
    COMPILED = "compiled"


class FieldKey(str, enum.Enum):
    SEARCH = "search"
    TYPE = "type"
    EXECUTION_TYPE = "execution_type"
    PLATFORMS = "platforms"
    CONTRACT_VERSION = "contract_version"
    ENV = "env"
    INPUT = "input"
    OUTPUT = "output"
    OPTIONAL = "optional"
    NULLABLE = "nullable"
    EXTRA = "extra"
    CODEC = "codec"
    QOS = "qos"
    ROUTING = "routing"
    FIELDS = "fields"
    ITEMS = "items"
    VARIANTS = "variants"
    MIN = "min"
    MAX = "max"
    UNIT = "unit"
    MAX_BYTES = "max_bytes"
    MAX_LENGTH = "max_length"
    MIN_ITEMS = "min_items"
    MAX_ITEMS = "max_items"
    FORMAT = "format"
    ENUM = "enum"
    ACTION = "action"
    DATA = "data"
    DEFAULT = "default"
    EXAMPLE = "example"
    SECRET = "secret"


class ManifestDocKey(str, enum.Enum):
    VIDEO = "video"
    PREVIEW = "preview"
    LINK = "link"
    SCHEMA = "schema"
    IMAGES = "images"
    MODELS = "models"
    ALGORITHM = "algorithm"
    INSTALLATION = "installation"


class FieldType(str, enum.Enum):
    BOOL = "bool"
    INT = "int"
    FLOAT = "float"
    STRING = "string"
    OBJECT = "object"
    ARRAY = "array"
    ANY = "any"
    BYTES = "bytes"


class PayloadCodec(str, enum.Enum):
    JSON = "json"
    UTF8 = "utf8"
    RAW = "raw"


class OutputRouting(str, enum.Enum):
    BROADCAST = "broadcast"
    SELECTED_LINK = "selected-link"


class FieldFormat(str, enum.Enum):
    UUID = "uuid"
