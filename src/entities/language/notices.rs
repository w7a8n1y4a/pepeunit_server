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
                OwnerAnnouncement => {
                    self.text("Instance announcement", "Объявление владельца инстанса")
                }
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
                Calibration => {
                    self.text("Performance calibration", "Калибровка производительности")
                }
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

    pub fn target_result(self, kind: OperationKind, status: OperationStatus) -> &'static str {
        match (kind, status) {
            (OperationKind::ScanPeer, OperationStatus::Success) => {
                self.text("Scan complete", "Опрос завершён")
            }
            (OperationKind::ScanPeer, OperationStatus::Error) => {
                self.text("Scan failed", "Опрос не завершён")
            }
            (OperationKind::UpdateRepo, OperationStatus::Success) => {
                self.text("Repository synced", "Синхронизация завершена")
            }
            (OperationKind::UpdateRepo, OperationStatus::Error) => {
                self.text("Sync failed", "Ошибка синхронизации")
            }
            _ => self.operation_status(status),
        }
    }

    pub fn operation_result(self, kind: OperationKind, result: &str) -> String {
        if matches!(kind, OperationKind::ScanPeer | OperationKind::ScanAllPeers) {
            let text = match result {
                "PeerTrustRequired" => self.text(
                    "Mutual trust is required",
                    "Требуется доверие между инстансами",
                ),
                "Unknown peer" => self.text("Instance not found", "Инстанс не найден"),
                "PeerKeyMismatch" => self.text("Instance key changed", "Изменился ключ инстанса"),
                "RequestTimeout" | "Background operation deadline exceeded" => {
                    self.text("Scan timed out", "Истекло время ожидания ответа")
                }
                "Connection refused" => self.text("Connection refused", "В соединении отказано"),
                "Federation scan complete" => self.text("Scan complete", "Опрос завершён"),
                _ => self.text("Could not complete the scan", "Не удалось завершить опрос"),
            };
            return text.into();
        }
        if matches!(
            kind,
            OperationKind::ImportAccount | OperationKind::ExportAccount
        ) {
            return self.transfer_detail(result);
        }
        if self == Self::En || matches!(kind, OperationKind::IntegrationTests) {
            return result.into();
        }
        if matches!(kind, OperationKind::Calibration) {
            let (capacity, reason) = if let Some((q, reason)) = result
                .strip_prefix("Q = ")
                .and_then(|s| s.split_once(" UnitIO/s. "))
            {
                (Some(q), reason.trim_end_matches('.'))
            } else if let Some(reason) = result
                .strip_suffix(". Calibration value unchanged.")
                .or_else(|| result.strip_suffix(". Previous capacity retained."))
            {
                (None, reason)
            } else {
                return result.into();
            };
            let reason = match reason {
                "CPU usage exceeded the target" => "Превышен порог загрузки CPU",
                "RAM usage exceeded the target" => "Превышен порог загрузки RAM",
                "Network usage exceeded the target" => "Превышен порог загрузки сети",
                "The message loop fell behind the target rate" => {
                    "Маршрут сообщения не выдержал заданный темп"
                }
                "MQTT delivery fell behind" => "Доставка MQTT не успевала за отправкой",
                "DataPipe could not save calibration messages" => {
                    "DataPipe не смог сохранить сообщения"
                }
                "All test rates passed" => "Пройдены все этапы, предел не найден",
                "Calibration interrupted" => "Калибровка прервана",
                "Could not read instance resource limits" => "Не удалось прочитать лимиты инстанса",
                "Could not measure CPU, memory or network usage" => {
                    "Не удалось измерить нагрузку на процессор, память или сеть"
                }
                "Could not start the calibration worker" => {
                    "Не удалось запустить процесс калибровки"
                }
                "The calibration worker could not complete the MQTT test" => {
                    "Не удалось выполнить проверку MQTT"
                }
                "The MQTT test timed out" => "Истекло время проверки MQTT",
                "MQTT delivery was too slow at the first step" => {
                    "На первом этапе сообщения MQTT доставлялись слишком медленно"
                }
                "UnitIO did not confirm all messages in time" => {
                    "UnitIO не подтвердил обработку всех сообщений вовремя"
                }
                "DataPipe did not confirm all calibration writes in time" => {
                    "DataPipe не подтвердил запись всех сообщений вовремя"
                }
                "Resource usage exceeded 70% at the first step" => {
                    "Уже на первом этапе нагрузка превысила 70%"
                }
                "Could not save the calibration result" => {
                    "Не удалось сохранить результат калибровки"
                }
                _ => "Ошибка калибровки",
            };
            return match capacity {
                Some(q) => format!("Q = {q} UnitIO/s. {reason}."),
                None => format!("{reason}. Значение Q не изменено."),
            };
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
            "Instance shutdown" => "Инстанс остановлен".into(),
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
