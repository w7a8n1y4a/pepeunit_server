use super::Language;
use crate::entities::{
    devices::{
        firmware::BackendCommand,
        topics::{Direction, Visibility},
        unit::FirmwareUpdateStatus,
    },
    federation::{CollectionStatus, PeerTrust},
    repositories::{CredentialStatus, RepoStatus},
    telemetry::logs::LogLevel,
};

impl Language {
    pub fn visibility(self, value: Visibility) -> &'static str {
        self.text(
            value.as_wire(),
            match value {
                Visibility::Public => "Публичный",
                Visibility::Internal => "Внутренний",
                Visibility::Private => "Приватный",
            },
        )
    }

    pub fn direction(self, value: Direction) -> &'static str {
        self.text(
            value.as_wire(),
            match value {
                Direction::Input => "Вход",
                Direction::Output => "Выход",
            },
        )
    }

    pub fn log_level(self, value: LogLevel) -> &'static str {
        self.text(
            value.as_wire(),
            match value {
                LogLevel::Debug => "Отладка",
                LogLevel::Info => "Информация",
                LogLevel::Warning => "Предупреждение",
                LogLevel::Error => "Ошибка",
                LogLevel::Critical => "Критическая ошибка",
            },
        )
    }

    pub fn peer_trust(self, value: PeerTrust) -> &'static str {
        self.text(
            value.as_wire(),
            match value {
                PeerTrust::Trust => "Доверенный",
                PeerTrust::Pending => "На проверке",
                PeerTrust::New => "Новый",
                PeerTrust::Blocking => "Заблокирован",
            },
        )
    }

    pub fn collection_status(self, value: CollectionStatus) -> &'static str {
        self.text(
            value.as_wire(),
            match value {
                CollectionStatus::Success => "Успешно",
                CollectionStatus::Timeout => "Время ожидания истекло",
                CollectionStatus::Error => "Ошибка",
                CollectionStatus::Blocking => "Блокировка",
            },
        )
    }

    pub fn repo_status(self, value: RepoStatus) -> &'static str {
        self.text(
            value.as_wire(),
            match value {
                RepoStatus::Updated => "Обновлён",
                RepoStatus::Processing => "В процессе",
                RepoStatus::Error => "Ошибка",
            },
        )
    }

    pub fn credentials(self, value: CredentialStatus) -> &'static str {
        match value {
            CredentialStatus::Valid => self.text("Valid", "Действительны"),
            CredentialStatus::NotVerified => self.text("Not verified", "Не проверены"),
            CredentialStatus::Error => self.text("Error", "Ошибка"),
        }
    }

    pub fn firmware_status(self, value: FirmwareUpdateStatus) -> &'static str {
        self.text(
            value.as_wire(),
            match value {
                FirmwareUpdateStatus::RequestSent => "Запрос отправлен",
                FirmwareUpdateStatus::Success => "Успешно",
                FirmwareUpdateStatus::Error => "Ошибка",
            },
        )
    }

    pub fn device_command(self, command: BackendCommand) -> &'static str {
        match command {
            BackendCommand::Update => self.text("Update firmware", "Обновить прошивку"),
            BackendCommand::EnvUpdate => self.text("Update environment", "Обновить окружение"),
            BackendCommand::IoTopicsUpdate => self.text("Update topics", "Обновить топики"),
            BackendCommand::LogSync => self.text("Sync logs", "Синхронизировать логи"),
            BackendCommand::Reset => self.text("Restart unit", "Перезапустить аппарат"),
        }
    }

    pub fn command_sent(self, command: BackendCommand) -> String {
        let name = self.device_command(command);
        match self {
            Self::En => format!("Command “{name}” sent to unit."),
            Self::Ru => format!("Команда «{name}» отправлена аппарату."),
        }
    }
}
