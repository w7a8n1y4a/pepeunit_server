import enum


class MessageProcessorStream(str, enum.Enum):
    NAME = "backend_message_processor"
    RELOAD = "reload"
