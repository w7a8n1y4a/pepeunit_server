use super::Language;
use crate::entities::{
    instances::monitoring::ResourceMetric,
    notifications::{ActivityNotice, NotificationKind},
    operations::{OperationKind, OperationStatus},
};

impl Language {
    pub fn notice_name(self, kind: NotificationKind) -> &'static str {
        use ActivityNotice::*;
        use OperationKind::*;
        match kind {
            NotificationKind::Activity(notice) => match notice {
                InstanceDailyState => {
                    self.text("Instance daily summary", "Сводка инстанса за сутки")
                }
                UnitDailySummary => self.text("Unit daily summary", "Сводка аппаратов за сутки"),
                InstanceResourceLimit => {
                    self.text("Instance resource limits", "Лимиты ресурсов инстанса")
                }
                DataPipeAlert => self.text("Data pipe alert", "Оповещение DataPipe"),
                FirmwareUpdateFailed => {
                    self.text("Firmware update failed", "Ошибка обновления прошивки")
                }
                FederationLink => self.text("Federation link", "Связь аппаратов"),
                FederationPending => self.text("New instance detected", "Обнаружен новый инстанс"),
                FederationKeyMismatch => {
                    self.text("Federation key mismatch", "Изменился ключ инстанса")
                }
            },
            NotificationKind::Operation(operation) => match operation {
                ExportAccount => self.text("Export Account", "Экспорт аккаунта"),
                ImportAccount => self.text("Import Account", "Импорт аккаунта"),
                IntegrationTests => self.text("Integration Tests", "Интеграционные тесты"),
                ScanPeer => self.text("Scan Peer", "Опрос инстанса"),
                ScanAllPeers => self.text("Scan All Peers", "Опрос доверенных инстансов"),
                UpdateRepo => self.text("Update Repo", "Обновление репозитория"),
                UpdateAllRepos => self.text("Update All Repos", "Обновление всех репозиториев"),
                UpdateAllUnitsFirmware => {
                    self.text("Update All Units Firmware", "Обновление всех прошивок")
                }
                RebootInstance => self.text("Reboot Instance", "Перезапуск инстанса"),
            },
        }
    }

    pub fn federation_pending_action(self) -> &'static str {
        self.text(
            "Open Moderation, verify the fingerprint and decide whether to trust this instance.",
            "Откройте раздел «Модерация», сверьте отпечаток и решите, доверять ли инстансу.",
        )
    }

    pub fn operation_status(self, status: OperationStatus) -> &'static str {
        match status {
            OperationStatus::Success => self.text("Success", "Успешно"),
            OperationStatus::Error => self.text("Error", "Ошибка"),
            OperationStatus::Running => self.text("Running", "Выполняется"),
        }
    }

    pub fn operation_result(self, kind: OperationKind, result: &str) -> String {
        if matches!(
            kind,
            OperationKind::ImportAccount | OperationKind::ExportAccount
        ) {
            return self.transfer_detail(result);
        }
        if self == Self::En || matches!(kind, OperationKind::IntegrationTests) {
            return result.into();
        }
        if let Some(counts) = result.strip_prefix("Synced ")
            && let Some((synced, rest)) = counts.split_once(" of ")
            && let Some((total, rest)) = rest.split_once(" repos, failed ")
            && let Some((failed, skipped)) = rest.split_once(", skipped ")
        {
            return format!("Обновлено {synced} из {total}, ошибок {failed}, пропущено {skipped}");
        }
        if let Some(counts) = result.strip_prefix("Updated ")
            && let Some((updated, failed)) = counts.split_once(", failed ")
        {
            return format!("Обновлено {updated}, ошибок {failed}");
        }
        match result {
            "Instance started" => "Инстанс запущен".into(),
            "Repo updated" => "Репозиторий обновлён".into(),
            "Federation scan complete" => "Опрос завершён".into(),
            "Instance shutdown" => "Инстанс остановлен".into(),
            "Unknown peer" => "Инстанс не найден".into(),
            "PeerTrustRequired" => "Требуется доверие между инстансами".into(),
            _ => self.diagnostic(result),
        }
    }

    pub fn metric_name(self, metric: ResourceMetric) -> &'static str {
        match metric {
            ResourceMetric::Cpu => "CPU",
            ResourceMetric::Ram => "RAM",
            ResourceMetric::Network => self.text("Network speed", "Скорость сети"),
            ResourceMetric::Postgres => "PostgreSQL",
            ResourceMetric::ClickHouse => "ClickHouse",
            ResourceMetric::MonthlyTraffic => self.text("Monthly traffic", "Месячный трафик"),
        }
    }

    pub fn firmware_error(self, message: &str) -> String {
        if self == Self::En {
            return message.into();
        }
        if let Some(time) = message.strip_prefix("Firmware update was not confirmed within ") {
            let time = time
                .replace('h', " ч ")
                .replace('m', " мин ")
                .replace('s', " с");
            return format!("Аппарат не подтвердил обновление за {time}");
        }
        match message {
            "Cannot publish update" => "Не удалось отправить команду обновления".into(),
            _ => self.diagnostic(message),
        }
    }
}
