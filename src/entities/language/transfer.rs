use super::Language;

impl Language {
    pub fn transfer_detail(self, detail: &str) -> String {
        if self == Self::En {
            return detail.to_owned();
        }
        detail
            .split('\n')
            .map(|line| {
                let Some((location, reason)) = line.rsplit_once(" — ") else {
                    return russian_reason(line).to_owned();
                };
                let name = if let Some(unit) = location.strip_prefix("Unit ") {
                    format!("Аппарат {unit}")
                } else if let Some(board) = location.strip_prefix("Dashboard ") {
                    format!("Дашборд {board}")
                } else {
                    location
                        .replacen("Repository ", "Репозиторий ", 1)
                        .replace(", tag ", ", тег ")
                        .replace(", asset ", ", файл ")
                };
                if let Some((variable, problem)) = reason.split_once(": ")
                    && variable.starts_with(".env ")
                {
                    return format!("{name} — {variable}: {}", russian_reason(problem));
                }
                format!("{name} — {}", russian_reason(reason))
            })
            .collect::<Vec<_>>()
            .join("\n")
    }
}

fn russian_reason(reason: &str) -> &str {
    match reason {
        "Use the type declared in unit.yml" => "Задайте тип значения, указанный в unit.yml",
        "Use a value within the limits declared in unit.yml" => {
            "Задайте значение в пределах, указанных в unit.yml"
        }
        "Reduce the value to the size allowed by unit.yml" => {
            "Уменьшите значение до размера, разрешённого в unit.yml"
        }
        "Choose a value listed in unit.yml" => {
            "Выберите одно из значений, перечисленных в unit.yml"
        }
        "Check the variable against unit.yml and export again" => {
            "Сверьте переменную с unit.yml и повторите экспорт"
        }
        "An export or import is already in progress for this account" => {
            "Для этого аккаунта уже выполняется экспорт или импорт. Дождитесь его окончания"
        }
        "The instance is processing ten account transfers" => {
            "На инстансе уже идут десять переносов. Повторите попытку позже"
        }
        "Could not start the account transfer. Try again" => {
            "Не удалось запустить перенос аккаунта. Повторите попытку"
        }
        "Instance shutdown" => "Инстанс остановлен. Повторите перенос после запуска",
        "Download interrupted" => "Скачивание архива прервано. Повторите экспорт",
        "Download timed out" => "Истекло время скачивания архива. Повторите экспорт",
        "Export timed out" => "Истекло время подготовки архива. Повторите экспорт",
        "Archive upload timed out" => "Истекло время загрузки архива. Повторите импорт",
        "Account import timed out" => "Истекло время импорта аккаунта. Повторите попытку",
        "Could not create the encrypted archive" => "Не удалось создать зашифрованный архив",
        "Could not restore the account data" => "Не удалось восстановить данные аккаунта",
        "Could not read the account data for export" => {
            "Не удалось прочитать данные аккаунта для экспорта"
        }
        "The active profile, image or notification settings are missing" => {
            "Для экспорта нужны активный профиль с изображением и настройки уведомлений"
        }
        "Could not read the account archive" => "Не удалось прочитать архив аккаунта",
        "Could not read the data limits on this instance" => {
            "Не удалось получить ограничения на размер данных на этом инстансе"
        }
        "Could not save the imported data. Try again" => {
            "Не удалось сохранить данные при импорте. Повторите попытку"
        }
        "Account archive exceeds 10 MiB" => "Размер архива аккаунта превышает 10 МиБ",
        "Select a non-empty account archive" => "Выберите непустой архив аккаунта",
        "Enter the 64 hexadecimal characters from the export notification" => {
            "Введите ключ из уведомления об экспорте. Он должен содержать 64 шестнадцатеричных символа"
        }
        "Archive decryption failed. Check that the file and key are from the same export" => {
            "Не удалось расшифровать архив. Проверьте, что файл и ключ получены при одном и том же экспорте"
        }
        "Invalid account archive contents. Export the account again" => {
            "Содержимое архива повреждено или не соответствует формату. Экспортируйте аккаунт заново"
        }
        "This account archive version is not supported" => {
            "Эта версия архива аккаунта не поддерживается"
        }
        "Invalid notification schedule in the archived profile" => {
            "В профиле из архива неверно указано время уведомлений"
        }
        "Unsupported language in the archived profile" => {
            "Язык профиля из архива не поддерживается"
        }
        "Unsupported time zone in the archived profile" => {
            "Часовой пояс профиля из архива не поддерживается"
        }
        "Unsupported font in the archived profile" => "Шрифт профиля из архива не поддерживается",
        "Invalid login in the archived profile" => "Недопустимый логин в профиле из архива",
        "Invalid account image" => "Некорректное изображение в архиве",
        "Image exceeds the instance limit" => "Размер изображения превышает ограничение инстанса",
        "Invalid import task" => "Задание импорта недоступно для этого аккаунта или уже завершено",
        "The destination account is no longer active" => "Аккаунт получателя больше не активен",
        "Import task was cancelled" => "Импорт отменён",
        "Invalid or duplicate identifier in archive" => {
            "В архиве есть недопустимый или повторяющийся идентификатор"
        }
        "Cannot open saved Git credentials. Update them before exporting" => {
            "Не удалось прочитать сохранённые данные доступа к Git. Обновите их перед экспортом"
        }
        "Private repository credentials are missing" => {
            "Нет данных доступа к закрытому репозиторию. Укажите их перед экспортом"
        }
        "Could not read the saved Git credentials on this instance" => {
            "Не удалось прочитать сохранённые на инстансе данные доступа к Git"
        }
        "Could not encrypt Git credentials on this instance" => {
            "Не удалось зашифровать данные доступа к Git на этом инстансе"
        }
        "Cannot read or prepare repository data" => {
            "Не удалось прочитать или подготовить данные репозитория"
        }
        "Invalid repository in archive" => "Некорректная запись о репозитории в архиве",
        "Git hosting request timed out" => "Истекло время ожидания ответа от Git-хостинга",
        "Git hosting request failed" => "Запрос к Git-хостингу завершился ошибкой",
        "Git hosting denied access. Check credentials" => {
            "Git-хостинг отклонил запрос. Проверьте данные доступа"
        }
        "Git hosting API rate limit exceeded" => {
            "Превышен лимит запросов к API Git-хостинга. Повторите попытку позже"
        }
        "Git resource not found or inaccessible" => {
            "Запрошенные данные не найдены на Git-хостинге или недоступны"
        }
        "Invalid unit.yml" => "Некорректный файл unit.yml",
        "unit.yml exceeds the size limit" => "Файл unit.yml превышает допустимый размер",
        "Git data exceeds the instance limit" => {
            "Размер данных из Git превышает ограничение инстанса"
        }
        "Git hosting request capacity exceeded" => {
            "Все доступные соединения с Git-хостингом заняты. Повторите попытку позже"
        }
        "Repository validation failed" => "Не удалось проверить репозиторий",
        "Invalid repository URL" => "Неверный URL репозитория",
        "Duplicate repository in archive" => "Запись о репозитории повторяется в архиве",
        "Missing tags or units in archive" => {
            "В архиве отсутствуют теги или аппараты этого репозитория"
        }
        "Credentials do not match repository visibility" => {
            "Данные доступа не соответствуют видимости репозитория"
        }
        "Repository is blocked on this instance" => {
            "Создание аппаратов из этого репозитория запрещено на инстансе"
        }
        "Repository visibility or Git platform differs on this instance" => {
            "Видимость репозитория или Git-платформа на этом инстансе отличается от указанной в архиве"
        }
        "Invalid private repository credentials" => {
            "Некорректные данные доступа к закрытому репозиторию"
        }
        "Missing or duplicate tag name" => "Имя тега отсутствует или повторяется",
        "Tag has no unit.yml" => "В теге отсутствует файл unit.yml",
        "Verified Git data exceeds the instance limit" => {
            "Общий размер проверенных данных из Git превышает ограничение инстанса"
        }
        "Release is not published" => "Релиз ещё не опубликован",
        "Release asset is missing" => "В релизе отсутствует файл прошивки",
        "Repository tag is no longer available" => "Тег больше не доступен в репозитории",
        "Repository changed or is syncing. Retry the import" => {
            "Репозиторий изменился или синхронизируется. Повторите импорт"
        }
        "unit.yml differs from the tag stored on this instance" => {
            "Файл unit.yml отличается от сохранённого для этого тега на инстансе"
        }
        "A Unit has no selected Git tag" => {
            "Для аппарата не выбран тег Git. Выберите версию перед экспортом"
        }
        "Missing Unit tag" => "В репозитории не найден тег аппарата",
        "Missing selected tag" => "Выбранный тег отсутствует в архиве",
        "Invalid Unit name" => "Недопустимое имя аппарата",
        "The selected tag belongs to another repository" => {
            "Выбранный тег относится к другому репозиторию"
        }
        "The selected tag is unavailable on the target branch" => {
            "Выбранный тег недоступен в целевой ветке"
        }
        "The current tag is missing or belongs to another repository" => {
            "Текущий тег отсутствует в архиве или относится к другому репозиторию"
        }
        "The UnitIO count differs from the selected unit.yml" => {
            "Количество входов и выходов отличается от указанного в выбранном unit.yml"
        }
        "Automatic updates require a release asset" => {
            "Для автоматических обновлений нужно выбрать файл релиза"
        }
        "Unit storage exceeds the instance limit" => {
            "Размер хранилища аппарата превышает ограничение инстанса"
        }
        "The Unit environment exceeds the instance limit" => {
            "Размер файла окружения превышает ограничение инстанса"
        }
        "The Unit state exceeds the instance limit" => {
            "Размер состояния аппарата превышает ограничение инстанса"
        }
        "Invalid Unit state report" => "Некорректный отчёт о состоянии аппарата",
        "Could not decrypt the saved environment" => {
            "Не удалось расшифровать сохранённое окружение аппарата"
        }
        "Invalid stored environment" => "Некорректное сохранённое окружение аппарата",
        "Could not decrypt the saved storage" => "Не удалось расшифровать хранилище аппарата",
        "Invalid Unit environment" => "Некорректное окружение аппарата в архиве",
        "Unit environment differs from its manifest" => {
            "Окружение аппарата не соответствует unit.yml выбранного тега"
        }
        "Invalid Unit key" => "Недопустимый ключ подписи или шифрования аппарата",
        "Could not read the Unit image" => "Не удалось прочитать изображение аппарата",
        "Could not prepare the new environment or storage" => {
            "Не удалось подготовить окружение или хранилище для нового аппарата"
        }
        "UnitIO differs from the selected manifest" => {
            "Вход или выход не соответствует выбранному unit.yml"
        }
        "Invalid or duplicate UnitIO identifier" => {
            "Недопустимый или повторяющийся идентификатор входа или выхода"
        }
        "Duplicate UnitIO topic" => "Топик входа или выхода повторяется",
        "Invalid saved input signals" => "Некорректные сохранённые сигналы для входа",
        "The link input is missing from the archive or is not an input" => {
            "Связь указывает на отсутствующий в архиве вход или на выход вместо входа"
        }
        "The link output is missing from the archive or is not an output" => {
            "Связь указывает на отсутствующий в архиве выход или на вход вместо выхода"
        }
        "Duplicate internal link" => "Внутренняя связь повторяется",
        "Incompatible internal link" => "Выход и вход внутренней связи несовместимы",
        "Could not check the internal links" => "Не удалось проверить внутренние связи",
        "A Unit with this name already exists. Rename it in the destination account and retry" => {
            "Аппарат с таким именем уже есть. Переименуйте его в аккаунте получателя и повторите импорт"
        }
        "A dashboard with this name already exists. Rename it in the destination account and retry" => {
            "Дашборд с таким именем уже есть. Переименуйте его в аккаунте получателя и повторите импорт"
        }
        "A newer release changed the selected version. Select the tag manually and export again" => {
            "Из-за нового релиза изменилась выбранная версия. Укажите тег вручную и повторите экспорт"
        }
        "Invalid dashboard" => "Неверное имя дашборда или превышен лимит панелей",
        "Invalid pending binding" => "Некорректная отложенная привязка",
        "Invalid dashboard source" => {
            "В архиве отсутствует источник данных дашборда или для управления указан выход"
        }
        "Invalid dashboard time range or refresh interval" => {
            "Недопустимый диапазон времени или интервал обновления дашборда"
        }
        "A control tile needs an input" => "Для панели управления нужен вход",
        "A firmware update control uses only an input" => {
            "Для обновления прошивки укажите только вход"
        }
        "A message control needs an input codec and no buttons or range" => {
            "Для отправки сообщений укажите кодек входа и уберите кнопки и диапазон"
        }
        "An input codec is used only by message controls" => {
            "Кодек входа используется только для отправки сообщений"
        }
        "A numeric control needs a valid range and no buttons" => {
            "Для числового поля нужен корректный диапазон без кнопок"
        }
        "A control tile needs an input and 1–16 buttons" => {
            "Для панели управления нужны вход и от 1 до 16 кнопок"
        }
        "A toggle needs two different payloads for its off and on positions" => {
            "Команды включения и выключения переключателя должны различаться"
        }
        "Each button needs a label of 1–120 characters" => {
            "Подпись каждой кнопки должна содержать от 1 до 120 символов"
        }
        "A button payload can contain up to 4096 bytes" => {
            "Сообщение кнопки не должно превышать 4096 байт"
        }
        "Button colors must use #RRGGBB hex notation" => "Цвета кнопок задаются в формате #RRGGBB",
        "A button can link up to eight commands with valid inputs and payloads" => {
            "Для кнопки допускается до восьми команд с корректными входами и сообщениями"
        }
        "A link must point to an application path, a tile, or an HTTP(S) address" => {
            "Ссылка должна вести на страницу приложения, панель или адрес HTTP(S)"
        }
        "A link label can contain 1–120 characters" => {
            "Подпись ссылки должна содержать от 1 до 120 символов"
        }
        "A dashboard formula must contain 1–256 characters" => {
            "Формула дашборда должна содержать от 1 до 256 символов"
        }
        "A target UCUM unit must contain 1–32 characters without spaces" => {
            "Целевая единица UCUM должна содержать от 1 до 32 символов без пробелов"
        }
        "Each tile must have an identifier and a title of 1–120 characters" => {
            "Для каждой панели нужны идентификатор и заголовок длиной от 1 до 120 символов"
        }
        "Tile coordinates or dimensions are outside the allowed grid" => {
            "Координаты или размеры панели выходят за пределы сетки"
        }
        "A unit of measurement can contain up to 32 characters" => {
            "Обозначение единицы измерения не должно превышать 32 символов"
        }
        "The minimum axis value must be less than the maximum" => {
            "Минимум оси должен быть меньше максимума"
        }
        "Tile colors must use #RRGGBB hex notation" => "Цвета панели задаются в формате #RRGGBB",
        "The tile has too many data sources" => "У панели слишком много источников данных",
        "The sample count requires a stat tile" => "Для подсчёта значений нужна панель статистики",
        "A value format requires a last-value stat tile" => {
            "Формат значения доступен для панели статистики с последним значением"
        }
        "An image format requires an image tile" => {
            "Формат изображения можно задать только для панели изображения"
        }
        "A Y-axis transform requires an XY chart" => "Преобразование оси Y доступно для графика XY",
        "An X-axis transform requires a data visualization" => {
            "Преобразование оси X доступно для визуализации данных"
        }
        "A note tile needs 1–4096 characters of text and no data sources" => {
            "Заметка должна содержать от 1 до 4096 символов текста без источников данных"
        }
        "Note text requires a note tile" => "Текст заметки доступен только на панели заметки",
        "Control and link tiles need matching settings and no data sources" => {
            "Для панелей управления и ссылок нужны соответствующие настройки без источников данных"
        }
        "Control and link settings require their matching tile type" => {
            "Настройки управления и ссылки должны соответствовать типу панели"
        }
        "An image tile needs one data source" => "Для изображения нужен один источник данных",
        "Each tile must have distinct sources and valid field paths" => {
            "Для панели нужны разные источники данных и корректные пути к полям"
        }
        "Each pending binding needs a distinct tile source or input and valid hints" => {
            "Для каждой отложенной привязки нужны отдельный источник или вход и корректные подсказки"
        }
        "Supply an encrypted account file and its 64-digit hexadecimal key" => {
            "Укажите зашифрованный файл аккаунта и его ключ из 64 шестнадцатеричных символов"
        }
        "Invalid Unit, tag, state or storage" => {
            "Некорректные данные аппарата, тега, состояния или хранилища"
        }
        "Unknown or incompatible UnitIO reference" => {
            "Неизвестная или несовместимая ссылка на вход или выход"
        }
        "Duplicate or invalid UnitIO" => "Повторяющийся или некорректный вход или выход",
        "Unsupported version or invalid profile" => {
            "Версия архива не поддерживается или профиль содержит ошибки"
        }
        "Unable to store a private export notification" => {
            "Не удалось сохранить личное уведомление об экспорте"
        }
        "Account data validation failed" => "Не удалось проверить данные аккаунта",
        "Account data conflict or storage error" => "Конфликт данных аккаунта или ошибка хранилища",
        "Archive decryption or format validation failed" => {
            "Не удалось расшифровать архив или проверить его формат"
        }
        _ => reason,
    }
}
