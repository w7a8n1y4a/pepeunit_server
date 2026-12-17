use std::borrow::Cow;

use thiserror::Error;

use crate::entities::{
    devices::literal::{LiteralError, LiteralIssue},
    shared::error_code::ErrorCode,
};

#[derive(Debug, Clone, Copy)]
pub enum FaultKind {
    Forbidden,
    Overloaded,
    Invalid,
    UserInvalid,
    PermissionInvalid,
    InstanceInvalid,
    PeerInvalid,
    OperationTaskInvalid,
    GitInvalid,
    GitPlatformInvalid,
    RepoInvalid,
    JsonInvalid,
    CipherInvalid,
    FeatureDisabled,
    DataPipeInvalid,
    UnitInvalid,
    UnitIoInvalid,
    MqttInvalid,
}

#[derive(Clone, Debug, Error)]
#[error("{message}")]
pub struct Fault {
    pub kind: FaultKind,
    pub code: ErrorCode,
    pub message: Cow<'static, str>,
    pub environment_issue: Option<Box<LiteralIssue>>,
}

#[derive(Debug, Error)]
pub enum ApplicationError {
    #[error(transparent)]
    Fault(#[from] Fault),
    #[error(transparent)]
    Internal(#[from] anyhow::Error),
}

impl ApplicationError {
    pub fn error_code(&self) -> Option<u32> {
        match self {
            Self::Fault(fault) => Some(fault.code.number()),
            Self::Internal(_) => None,
        }
    }
}

impl Fault {
    pub fn environment_invalid(kind: FaultKind, code: ErrorCode, error: LiteralError) -> Self {
        let issue = error.into_issue();
        Self {
            kind,
            code,
            message: issue.to_string().into(),
            environment_issue: Some(Box::new(issue)),
        }
    }

    pub fn overloaded(message: impl Into<Cow<'static, str>>) -> Self {
        Self {
            kind: FaultKind::Overloaded,
            code: ErrorCode::HttpCapacity,
            message: message.into(),
            environment_issue: None,
        }
    }

    pub fn mqtt_invalid(code: ErrorCode, message: impl Into<Cow<'static, str>>) -> Self {
        Self {
            kind: FaultKind::MqttInvalid,
            code,
            message: message.into(),
            environment_issue: None,
        }
    }

    pub fn unit_invalid(code: ErrorCode, message: impl Into<Cow<'static, str>>) -> Self {
        Self {
            kind: FaultKind::UnitInvalid,
            code,
            message: message.into(),
            environment_issue: None,
        }
    }

    pub fn unit_io_invalid(code: ErrorCode, message: impl Into<Cow<'static, str>>) -> Self {
        Self {
            kind: FaultKind::UnitIoInvalid,
            code,
            message: message.into(),
            environment_issue: None,
        }
    }

    pub fn feature_disabled() -> Self {
        Self {
            kind: FaultKind::FeatureDisabled,
            code: ErrorCode::FeatureDisabled,
            message: "This feature has been disabled by the instance Owner".into(),
            environment_issue: None,
        }
    }

    pub fn data_pipe_invalid(code: ErrorCode, message: impl Into<Cow<'static, str>>) -> Self {
        Self {
            kind: FaultKind::DataPipeInvalid,
            code,
            message: message.into(),
            environment_issue: None,
        }
    }

    pub fn forbidden(code: ErrorCode, message: impl Into<Cow<'static, str>>) -> Self {
        Self {
            kind: FaultKind::Forbidden,
            code,
            message: message.into(),
            environment_issue: None,
        }
    }

    pub fn invalid(code: ErrorCode, message: impl Into<Cow<'static, str>>) -> Self {
        Self {
            kind: FaultKind::Invalid,
            code,
            message: message.into(),
            environment_issue: None,
        }
    }

    pub fn user_invalid(code: ErrorCode, message: impl Into<Cow<'static, str>>) -> Self {
        Self {
            kind: FaultKind::UserInvalid,
            code,
            message: message.into(),
            environment_issue: None,
        }
    }

    pub fn permission_invalid(code: ErrorCode, message: impl Into<Cow<'static, str>>) -> Self {
        Self {
            kind: FaultKind::PermissionInvalid,
            code,
            message: message.into(),
            environment_issue: None,
        }
    }

    pub fn instance_invalid(code: ErrorCode, message: impl Into<Cow<'static, str>>) -> Self {
        Self {
            kind: FaultKind::InstanceInvalid,
            code,
            message: message.into(),
            environment_issue: None,
        }
    }

    pub fn peer_invalid(code: ErrorCode, message: impl Into<Cow<'static, str>>) -> Self {
        Self {
            kind: FaultKind::PeerInvalid,
            code,
            message: message.into(),
            environment_issue: None,
        }
    }

    pub fn operation_task_invalid(code: ErrorCode, message: impl Into<Cow<'static, str>>) -> Self {
        Self {
            kind: FaultKind::OperationTaskInvalid,
            code,
            message: message.into(),
            environment_issue: None,
        }
    }

    pub fn git_invalid(code: ErrorCode, message: impl Into<Cow<'static, str>>) -> Self {
        Self {
            kind: FaultKind::GitInvalid,
            code,
            message: message.into(),
            environment_issue: None,
        }
    }

    pub fn git_platform_invalid(code: ErrorCode, message: &'static str) -> Self {
        Self {
            kind: FaultKind::GitPlatformInvalid,
            code,
            message: message.into(),
            environment_issue: None,
        }
    }

    pub fn repo_invalid(code: ErrorCode, message: impl Into<Cow<'static, str>>) -> Self {
        Self {
            kind: FaultKind::RepoInvalid,
            code,
            message: message.into(),
            environment_issue: None,
        }
    }

    pub fn json_invalid(code: ErrorCode, message: &'static str) -> Self {
        Self {
            kind: FaultKind::JsonInvalid,
            code,
            message: message.into(),
            environment_issue: None,
        }
    }

    pub fn cipher_invalid(code: ErrorCode, message: String) -> Self {
        Self {
            kind: FaultKind::CipherInvalid,
            code,
            message: message.into(),
            environment_issue: None,
        }
    }
}
