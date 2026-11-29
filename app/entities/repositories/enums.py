import enum


class GitPlatform(str, enum.Enum):
    """
    Types git platforms
    """

    GITLAB = "Gitlab"
    GITHUB = "Github"


class RepoStatus(str, enum.Enum):
    """
    Types of state Repo
    """

    UPDATED = "Updated"
    PROCESSING = "Processing"
    ERROR = "Error"


class CredentialStatus(str, enum.Enum):
    """
    Types of state CredentialStatus
    """

    VALID = "Valid"
    NOT_VERIFIED = "NotVerified"
    ERROR = "Error"


class RepoType(str, enum.Enum):
    """
    Types of log levels
    """

    PRIVATE = "Private"
    PUBLIC = "Public"
