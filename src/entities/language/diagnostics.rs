use super::Language;
use crate::entities::shared::error_code::ErrorCode;

impl Language {
    pub fn http_reason(self, kind: &str) -> &str {
        if self == Self::En {
            return kind;
        }
        match kind {
            "Account migration" => "Перенос аккаунта",
            "Validation Error" => "Ошибка проверки данных",
            "No Access" => "Нет доступа",
            "User Validation Error" => "Ошибка проверки пользователя",
            "Permission Validation Error" => "Ошибка проверки прав",
            "Instance Validation Error" => "Ошибка проверки инстанса",
            "Peer Validation Error" => "Ошибка проверки соседнего инстанса",
            "Operation Task Validation Error" => "Ошибка проверки операции",
            "Git Repo Validation Error" | "Repo Validation Error" => "Ошибка проверки репозитория",
            "Git Platform Client Error" => "Ошибка обращения к Git-платформе",
            "JSON Decode Error" => "Ошибка чтения JSON",
            "Cipher Error" => "Ошибка шифрования",
            "Feature Flag Error" => "Функция отключена",
            "DataPipe Validation Error" => "Ошибка проверки DataPipe",
            "Unit Validation Error" => "Ошибка проверки аппарата",
            "UnitIO Validation Error" => "Ошибка проверки I/O",
            "MQTT Error" => "Ошибка MQTT",
            "Payload Too Large" => "Слишком большой объём данных",
            "Service Unavailable" => "Сервис недоступен",
            "Too Many Requests" => "Слишком много запросов",
            _ => kind,
        }
    }

    pub fn diagnostic(self, message: &str) -> String {
        if self == Self::En {
            return message.to_owned();
        }
        self.translate_detail(message)
            .unwrap_or_else(|| message.to_owned())
    }

    pub(super) fn translate_detail(self, message: &str) -> Option<String> {
        if let Some((id, _reason)) = message
            .strip_prefix("PUER")
            .and_then(|v| v.split_once(": "))
            && let Some(code) = id.parse().ok().and_then(ErrorCode::from_number)
        {
            return Some(format!("PUER{id}: {}", Self::russian_error(code)));
        }
        let fixed = match message {
            "Request a new wallet challenge" => "Запросите новое сообщение для привязки кошелька.",
            "The Ethereum wallet signature is invalid" => "Подпись кошелька Ethereum неверна.",
            "Federation time synchronization failed: NTP sample unavailable" => {
                "Не удалось синхронизировать время федерации по NTP"
            }
            "Field required" => "Обязательное поле",
            "Input should be a valid list" => "Ожидается список",
            "Input should be a valid dictionary"
            | "Input should be a valid dictionary or object to extract fields from" => {
                "Ожидается объект с именованными полями"
            }
            "Input should be a valid boolean"
            | "Input should be a valid boolean, unable to interpret input" => {
                "Ожидается логическое значение true или false"
            }
            "Input should be a valid integer"
            | "Input should be a valid integer, got a number with a fractional part"
            | "Input should be a valid integer, unable to parse string as an integer" => {
                "Введите целое число"
            }
            "Input should be a valid number"
            | "Input should be a valid number, unable to parse string as a number" => {
                "Введите число"
            }
            "Input should be a valid string" => "Ожидается строка",
            "Input should be a valid string or number" => "Ожидается строка или число",
            "Input should have timezone info" => "Укажите часовой пояс",
            "String should have at least 1 character" => "Введите хотя бы один символ",
            "UUID input should be a string, bytes or UUID object" => "Укажите UUID",
            "Extra inputs are not permitted" => "Неизвестное поле",
            "JSON decode error" => "Не удалось прочитать JSON",
            "Expecting value" => "Ожидается значение",
            "Invalid datetime" | "invalid datetime" => "Некорректная дата или время",
            "Data DataPipe config is invalid" => "Неверная конфигурация DataPipe",
            "DataPipe is None" => "Конфигурация DataPipe не задана",
            "Aggregation requires Number mode and an int or float UnitIO" => {
                "Для агрегации нужны режим Number и I/O типа int или float"
            }
            "Multiplication and rounding require Number mode and an int or float UnitIO" => {
                "Для умножения и округления нужны режим Number и I/O типа int или float"
            }
            "Slicing requires Text mode" => "Для среза нужен режим Text",
            "Both threshold_min and threshold_max are required for RANGE threshold" => {
                "Для RANGE укажите threshold_min и threshold_max"
            }
            "aggregation_functions is required for AGGREGATION" => {
                "Для AGGREGATION укажите aggregation_functions"
            }
            "end must be provided for TO_DATE" => "Для TO_DATE укажите end",
            "filtering_values must be numeric for NUMBER input" => {
                "В режиме NUMBER значения filtering_values должны быть числами"
            }
            "filtering_values must be strings for TEXT input" => {
                "В режиме TEXT значения filtering_values должны быть строками"
            }
            "n_records_count is required for N_RECORDS" => "Для N_RECORDS укажите n_records_count",
            "start and end must be provided for DATE_RANGE" => "Для DATE_RANGE укажите start и end",
            "start must be before end for DATE_RANGE" => {
                "Для DATE_RANGE значение start должно быть раньше end"
            }
            "start must be provided for FROM_DATE" => "Для FROM_DATE укажите start",
            "threshold_max is required for MAX threshold" => "Для MAX укажите threshold_max",
            "threshold_min is required for MIN threshold" => "Для MIN укажите threshold_min",
            "threshold_min must be less than threshold_max" => {
                "threshold_min должен быть меньше threshold_max"
            }
            "time_window_size is required" => "Укажите time_window_size",
            "type_value_threshold is not applicable to TEXT input"
            | "type_value_threshold is not applicable to Text input" => {
                "В текстовом режиме нельзя задавать type_value_threshold"
            }
            "MQTT not connected" | "MQTT client is not connected" => "Нет подключения к MQTT",
            "Repo sync failed" => "Не удалось синхронизировать репозиторий",
            "Connection refused" => "В соединении отказано",
            "PeerKeyMismatch" => "Отпечаток ключа инстанса изменился",
            "PeerTrustRequired" => "Требуется доверие между инстансами",
            "Unknown peer" => "Инстанс не найден",
            _ => return self.format_diagnostic(message),
        };
        Some(fixed.to_owned())
    }

    fn format_diagnostic(self, message: &str) -> Option<String> {
        if let Some((field, range)) = message.split_once(" must be within the UnitIO range ") {
            return Some(format!("{field} должен быть в диапазоне I/O {range}"));
        }
        if let Some(mode) = message
            .strip_prefix("filtering_values is required for ")
            .and_then(|s| s.strip_suffix(" filtering"))
        {
            return Some(format!("Для фильтра {mode} укажите filtering_values"));
        }
        if let Some(bytes) = message
            .strip_prefix("Unit manifest exceeds ")
            .and_then(|s| s.strip_suffix(" bytes"))
        {
            return Some(format!("Размер unit.yml превышает {bytes} байт"));
        }
        if let Some(bytes) = message
            .strip_prefix("Query should have at most ")
            .and_then(|s| s.strip_suffix(" bytes"))
        {
            return Some(format!("Строка запроса не должна превышать {bytes} байт"));
        }
        if let Some(limit) = message
            .strip_prefix("List should have at most ")
            .and_then(|s| s.strip_suffix(" items"))
        {
            return Some(format!("В списке должно быть не больше {limit} элементов"));
        }
        if let Some((field, reason)) = message.split_once(": ")
            && let Some(detail) = self.translate_detail_without_prefix(reason)
        {
            return Some(format!("{field}: {detail}"));
        }
        self.translate_detail_without_prefix(message)
    }

    fn translate_detail_without_prefix(self, message: &str) -> Option<String> {
        for (en, ru) in [
            (
                "Input should be a valid dictionary or instance of ",
                "Ожидается объект типа ",
            ),
            ("Input should be a valid UUID, ", "Некорректный UUID. "),
            (
                "Input should be a valid datetime or date, ",
                "Неверная дата или время. ",
            ),
            (
                "Input should be greater than or equal to ",
                "Минимальное значение — ",
            ),
            (
                "Input should be less than or equal to ",
                "Максимальное значение — ",
            ),
            ("Input should be ", "Ожидается "),
            (
                "String should match pattern ",
                "Строка должна соответствовать шаблону ",
            ),
            (
                "Value error, Invalid YAML document ",
                "Не удалось прочитать YAML ",
            ),
            (
                "Invalid time_window_size. Must be one of: ",
                "Допустимые значения time_window_size: ",
            ),
            (
                "Number mode requires int or float UnitIO. This UnitIO is ",
                "Для Number нужен I/O типа int или float. Текущий тип — ",
            ),
            (
                "max_size must be <= ",
                "Значение max_size не должно превышать ",
            ),
            (
                "n_records_count must be between 1 and ",
                "Значение n_records_count должно быть от 1 до ",
            ),
        ] {
            if let Some(suffix) = message.strip_prefix(en) {
                return Some(format!("{ru}{}", suffix.replace(" or ", " или ")));
            }
        }
        None
    }
}
