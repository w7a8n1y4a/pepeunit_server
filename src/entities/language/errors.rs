use super::Language;
use crate::entities::shared::error_code::ErrorCode;

impl Language {
    pub fn fault(self, code: ErrorCode, message: &str) -> String {
        if self == Self::En {
            return message.to_owned();
        }
        if matches!(
            code,
            ErrorCode::AccountArchiveInvalid
                | ErrorCode::AccountArchiveTooLarge
                | ErrorCode::AccountArchiveUnavailable
                | ErrorCode::InstanceMigrationLimitExceeded
                | ErrorCode::AccountMigrationAlreadyRunning
        ) {
            return self.transfer_detail(message);
        }
        if let Some(detail) = self.translate_detail(message) {
            return detail;
        }
        Self::russian_error(code).to_owned()
    }

    pub(super) fn russian_error(code: ErrorCode) -> &'static str {
        match code {
            ErrorCode::AccessTokenExpired => "Сессия истекла. Войдите в инстанс заново.",
            ErrorCode::AccessTokenInvalid => {
                "Сервер не принял токен входа. Войдите в инстанс заново."
            }
            ErrorCode::AccessAgentBlockedOrNotFound => {
                "Аккаунт заблокирован или удалён на этом инстансе."
            }
            ErrorCode::AccessUserBlocked => "Пользователь заблокирован владельцем инстанса.",
            ErrorCode::AccessUserNotFound => "Пользователь не найден.",
            ErrorCode::AccessUnitNotFound => "Юнит не найден.",
            ErrorCode::AccessInvalidAgentType => "Сервер не распознал, кто выполняет запрос.",
            ErrorCode::AccessUnknownAgentType => "Сервер не распознал, кто выполняет запрос.",
            ErrorCode::AccessAgentTypeNotAllowed => {
                "Это действие недоступно для такого типа доступа: оно только для пользователей или только для юнитов."
            }
            ErrorCode::AccessRoleNotAllowed => {
                "Для этого действия нужна другая роль. Обратитесь к владельцу инстанса."
            }
            ErrorCode::AccessNotCreator => "Менять объект может только его создатель.",
            ErrorCode::AccessUnitRequestDenied => {
                "У юнита нет доступа к этим данным. Откройте доступ в настройках юнита."
            }
            ErrorCode::AccessUnitInputDenied => {
                "Юнит не может писать в этот вход: он не перезаписываемый."
            }
            ErrorCode::AccessVisibilityLevelNotAllowed => {
                "Такой уровень видимости здесь не разрешён."
            }
            ErrorCode::AccessPrivateRepo => "Приватный репозиторий здесь не разрешён.",
            ErrorCode::AccessPrivateVisibility => "Приватный уровень видимости здесь не разрешён.",
            ErrorCode::AccessRepoOnly => "Действие применимо только к репозиторию.",
            ErrorCode::AccessRepoUsersOnly => {
                "Операции с репозиториями доступны только пользователям, не юнитам."
            }
            ErrorCode::AccessRepoNoCredentials => {
                "У репозитория нет учётных данных. Добавьте токен доступа к нему."
            }
            ErrorCode::AccessNoPlatformCredentials => {
                "У вас нет токена Git-платформы. Добавьте его в учётных данных."
            }
            ErrorCode::AccessPlatformCredentialsStatus => {
                "Токен Git-платформы не подходит: он не проверен или с ошибкой."
            }
            ErrorCode::AccessNotificationNotAllowed => {
                "Нет доступа к этому уведомлению: оно принадлежит другому пользователю."
            }
            ErrorCode::AccessIconOwnerOnly => "Менять эту иконку может только её владелец.",
            ErrorCode::AccessDockedUnitOnly => {
                "Доступно только самому юниту, к которому относится топик."
            }
            ErrorCode::AccessTopicDestinationInvalid => "Такого типа топика не существует.",
            ErrorCode::AccessChallengeInvalid => "Вход не удался: проверка ключа повреждена.",
            ErrorCode::AccessChallengeDomainMismatch => {
                "Вход не удался: проверка выдана для другого адреса инстанса."
            }
            ErrorCode::AccessChallengeUsedOrExpired => {
                "Вход не удался: проверка ключа уже использована или устарела. Повторите вход."
            }
            ErrorCode::AccessChallengeExpired => "Проверка ключа устарела. Повторите вход.",
            ErrorCode::AccessSignatureMismatch => {
                "Подпись не подошла: ключ в клиенте не совпадает с ключом аккаунта."
            }
            ErrorCode::CipherContentTooLong => "Текст для шифрования длиннее допустимого.",
            ErrorCode::CipherEnvJsonInvalid => {
                "Не удалось прочитать сохранённое окружение аппарата."
            }
            ErrorCode::DashboardNotFound => "Дашборд не найден.",
            ErrorCode::DashboardPanelNotFound => "Панель не найдена.",
            ErrorCode::PanelsUnitIosNotFound => "Узел не подключён к этой панели.",
            ErrorCode::DashboardUuidInvalid => "Идентификатор дашборда записан неверно.",
            ErrorCode::DatapipeBulkCreateLastValueUnavailable => {
                "Для типа «последнее значение» нельзя загрузить много записей сразу."
            }
            ErrorCode::DatapipeNoData => "Данных за этот период нет.",
            ErrorCode::DatapipeNotActive => "DataPipe выключен. Сначала включите его.",
            ErrorCode::DatapipeNotFilled => "Конфиг DataPipe пуст. Сначала заполните его.",
            ErrorCode::DatapipeLastValueUnsupported => {
                "Тип «последнее значение» не подходит для этого действия."
            }
            ErrorCode::DatapipeIsNone => "У этого узла нет DataPipe.",
            ErrorCode::DatapipeConfigInvalid => "Конфиг DataPipe не прошёл проверку.",
            ErrorCode::DatapipeConfigJsonInvalid => "Конфиг DataPipe не читается как YAML.",
            ErrorCode::DatapipeActiveFromDateStart => "Для периода «с даты» нужно указать начало.",
            ErrorCode::DatapipeActiveToDateEnd => "Для периода «до даты» нужно указать конец.",
            ErrorCode::DatapipeActiveRangeBounds => {
                "Для периода «диапазон дат» нужны и начало, и конец."
            }
            ErrorCode::DatapipeActiveRangeOrder => "Начало периода должно быть раньше конца.",
            ErrorCode::DatapipeFilterValuesNumber => {
                "Для числового входа значения фильтра должны быть числами."
            }
            ErrorCode::DatapipeFilterValuesText => {
                "Для текстового входа значения фильтра должны быть строками."
            }
            ErrorCode::DatapipeThresholdMinRequired => {
                "Для порога «минимум» нужно задать нижнюю границу."
            }
            ErrorCode::DatapipeThresholdMaxRequired => {
                "Для порога «максимум» нужно задать верхнюю границу."
            }
            ErrorCode::DatapipeThresholdRangeRequired => {
                "Для порога «диапазон» нужны обе границы: нижняя и верхняя."
            }
            ErrorCode::DatapipeThresholdRangeOrder => {
                "Нижняя граница порога должна быть меньше верхней."
            }
            ErrorCode::DatapipeMaxSize => "Максимальный размер записи больше допустимого.",
            ErrorCode::DatapipeNRecordsRequired => {
                "Для политики «N записей» нужно указать их количество."
            }
            ErrorCode::DatapipeNRecordsRange => "Количество записей должно быть от 1 до 1024.",
            ErrorCode::DatapipeTimeWindowRequired => "Нужно указать размер временного окна.",
            ErrorCode::DatapipeTimeWindowInvalid => {
                "Такого размера окна нет. Выберите из списка допустимых."
            }
            ErrorCode::DatapipeAggregationFunctionsRequired => {
                "Для агрегации нужно выбрать хотя бы одну функцию."
            }
            ErrorCode::DatapipeFilteringValuesRequired => {
                "Для выбранной фильтрации нужно задать значения."
            }
            ErrorCode::DatapipeThresholdNotForText => {
                "Порог не применяется к текстовому входу, он только для чисел."
            }
            ErrorCode::DatapipeIoTypeMismatch => {
                "Режим DataPipe несовместим с типом данных топика."
            }
            ErrorCode::DatapipeIoRangeMismatch => {
                "Порог или значение фильтра выходит за объявленный диапазон топика."
            }
            ErrorCode::DatapipeCsvWindowDatetime => {
                "В CSV время записи не попадает в допустимое окно."
            }
            ErrorCode::DatapipeCsvNRecordsLimit => "В CSV записей больше, чем разрешает конфиг.",
            ErrorCode::DatapipeCsvWindowSeconds => "В CSV границы окна должны быть без секунд.",
            ErrorCode::DatapipeCsvWindowOrder => "В CSV конец окна раньше его начала.",
            ErrorCode::DatapipeCsvWindowMinDelta => {
                "В CSV время записи слишком далеко от конца окна."
            }
            ErrorCode::DatapipeCsvWindowSizeMismatch => {
                "В CSV длина окна не совпадает с размером окна в конфиге."
            }
            ErrorCode::DatapipeCsvPreviousWindowSize => {
                "В CSV окна идут не подряд: между ними разрыв или перекрытие."
            }
            ErrorCode::DatapipeCsvMaxRate => "В CSV записи идут чаще, чем разрешает конфиг.",
            ErrorCode::DatapipeCsvLastUnique => {
                "В CSV значение повторяет предыдущее, а конфиг пропускает повторы."
            }
            ErrorCode::DatapipeCsvMaxSize => "В CSV значение длиннее допустимого.",
            ErrorCode::DatapipeCsvNotMonotonic => "В CSV время записей идёт не по возрастанию.",
            ErrorCode::DatapipeCsvBeforeActiveStart => {
                "В CSV запись раньше начала периода работы DataPipe."
            }
            ErrorCode::DatapipeCsvAfterActiveEnd => {
                "В CSV запись позже конца периода работы DataPipe."
            }
            ErrorCode::DatapipeCsvOutsideActiveRange => "В CSV запись вне периода работы DataPipe.",
            ErrorCode::DatapipeCsvNotInWhitelist => {
                "В CSV значение отсутствует в белом списке конфига."
            }
            ErrorCode::DatapipeCsvInBlacklist => "В CSV значение есть в чёрном списке конфига.",
            ErrorCode::DatapipeCsvBelowThreshold => "В CSV значение ниже нижнего порога.",
            ErrorCode::DatapipeCsvAboveThreshold => "В CSV значение выше верхнего порога.",
            ErrorCode::DatapipeCsvOutsideThreshold => "В CSV значение вне порогов конфига.",
            ErrorCode::DatapipeCsvStateNotText => "В CSV значение должно быть текстом.",
            ErrorCode::DatapipeCsvStateNotNumber => "В CSV значение должно быть числом.",
            ErrorCode::DatapipeCsvDatetimeInvalid => {
                "В CSV дата записана неверно. Нужен формат ISO, например 2026-01-31T12:00:00."
            }
            ErrorCode::DatapipeRelativeTimeInvalid => {
                "Такого относительного интервала нет. Выберите из списка допустимых."
            }
            ErrorCode::FeatureDisabled => "Эту функцию отключил владелец инстанса.",
            ErrorCode::GitPlatformTimeout => "Git-платформа не ответила вовремя. Повторите позже.",
            ErrorCode::GitPlatformRequestFailed => {
                "Запрос к Git-платформе не удался. Проверьте адрес репозитория и повторите позже."
            }
            ErrorCode::GitPlatformInvalidCredentials => {
                "Git-платформа не приняла токен. Он неверный или истёк."
            }
            ErrorCode::GitPlatformRateLimit => {
                "Git-платформа ограничила число запросов. Подождите и повторите."
            }
            ErrorCode::GitRepoVersionMissing => {
                "В репозитории нет тегов с версиями, поэтому выбрать версию нельзя."
            }
            ErrorCode::GitRepoCommitWithoutTag => {
                "У этого коммита нет тега. Выберите коммит с тегом."
            }
            ErrorCode::GitRepoCommitNotFound => "Такого коммита в репозитории нет.",
            ErrorCode::GitRepoEnvUnresolved => "В .env не заполнены обязательные переменные.",
            ErrorCode::GitRepoBranchNotFound => "Такой ветки в репозитории нет.",
            ErrorCode::GitRepoCommitNotInBranch => "Этого коммита нет в выбранной ветке.",
            ErrorCode::GitRepoTagNoPlatforms => {
                "У выбранного тега нет собранных платформ. Выберите другой тег."
            }
            ErrorCode::GitRepoPlatformNotFound => {
                "Для этого тега такой платформы нет. Выберите из доступных."
            }
            ErrorCode::GitRepoNotExist => {
                "Репозиторий не скачан на сервер. Запустите синхронизацию."
            }
            ErrorCode::GitRepoInvalidUrlOrCredentials => {
                "Адрес репозитория или токен неверны, либо у токена нет доступа."
            }
            ErrorCode::GitRepoFileNotFound => "В этом коммите нет нужного файла.",
            ErrorCode::GitRepoTooLarge => "Репозиторий больше разрешённого размера.",
            ErrorCode::GitRepoEnvJsonInvalid => "Проверьте формат и значения переменных в .env.",
            ErrorCode::GitRepoCommitMissing => {
                "Нет данных о коммите. Синхронизируйте репозиторий и повторите попытку."
            }
            ErrorCode::GitRepoUnitManifestInvalid => "Манифест unit.yml не прошёл проверку.",
            ErrorCode::GitRepoUnitManifestTooLarge => "Файл unit.yml превышает допустимый размер.",
            ErrorCode::GitRepoTagNotFound => {
                "Тег недоступен. Синхронизируйте репозиторий и выберите тег."
            }
            ErrorCode::GitRepoTagNotInBranch => "Тега нет в выбранной ветке.",
            ErrorCode::GitRepoAssetNotFound => "Выберите доступный файл релиза.",
            ErrorCode::DashboardSettingsInvalid => "Не удалось сохранить настройки панели.",
            ErrorCode::DashboardNameNotUnique => "Панель с таким названием уже есть.",
            ErrorCode::DashboardRevisionConflict => {
                "Панель уже изменена. Обновите её перед сохранением."
            }
            ErrorCode::IconTooLarge => "Картинка больше 128 КБ.",
            ErrorCode::IconNotPng => "Нужен файл PNG.",
            ErrorCode::IconWrongSize => "Размер картинки должен быть 192×192 пикселя.",
            ErrorCode::IconTargetUnsupported => "Для этого объекта иконку задать нельзя.",
            ErrorCode::IconNotFound => "Иконка не найдена.",
            ErrorCode::InstanceCacheNotInitialized => {
                "Инстанс ещё запускается. Подождите немного и повторите."
            }
            ErrorCode::InstanceIntegrationTestsFailed => {
                "Проверка инстанса не прошла. Подробности в логах сервера."
            }
            ErrorCode::InstanceSettingsNotFound => "Настройка не найдена.",
            ErrorCode::InstanceSettingsInvalid => "Значение настройки не прошло проверку.",
            ErrorCode::InstanceResourcePeriodInvalid => {
                "Начало периода замеров должно быть раньше окончания."
            }
            ErrorCode::HttpRateLimit => "Слишком много запросов. Повторите немного позже.",
            ErrorCode::HttpCapacity => "Инстанс занят. Повторите немного позже.",
            ErrorCode::HttpBodyTooLarge => "Размер запроса превышает лимит инстанса.",
            ErrorCode::HttpResultTooLarge => "Объём данных превышает лимит инстанса.",
            ErrorCode::InstanceSettingsEmailInvalid => {
                "Почта владельца записана неверно. Укажите адрес или оставьте пустым."
            }
            ErrorCode::InstanceSettingsTelegramTokenInvalid => {
                "Токен Telegram-бота должен выглядеть как 123456:ABC-def или быть пустым."
            }
            ErrorCode::InstanceSettingsCountRateInvalid => {
                "Лимит записывается как 20/s или 20/m: число в секунду или в минуту."
            }
            ErrorCode::InstanceSettingsBytesRateInvalid => {
                "Лимит записывается как 1MB/s: объём в секунду."
            }
            ErrorCode::InstanceSettingsGithubTokenPair => {
                "Имя и токен GitHub задаются вместе: заполните оба поля или оба очистите."
            }
            ErrorCode::LinkNotFound => "Связь не найдена.",
            ErrorCode::LinkExists => "Эти узлы уже связаны.",
            ErrorCode::LinkIncompatible => "Выход и вход несовместимы по типу или ограничениям.",
            ErrorCode::MqttPayloadTooLarge => "Сообщение больше допустимого размера.",
            ErrorCode::MqttTopicDomain => "Топик относится к другому домену, не к этому инстансу.",
            ErrorCode::MqttPublishLoopNotInitialized => {
                "MQTT на сервере ещё не запущен. Повторите позже."
            }
            ErrorCode::MqttPublishDisconnected => {
                "Сервер потерял связь с MQTT-брокером. Повторите позже."
            }
            ErrorCode::MqttPublishFailed => "Сообщение в MQTT отправить не удалось.",
            ErrorCode::MqttTopicStruct => "Топик составлен неверно: ожидается 2 или 3 части.",
            ErrorCode::NotificationNotFound => "Уведомление не найдено.",
            ErrorCode::NotificationTimeInvalid => "Время рассылки записывается как ЧЧ:ММ по UTC.",
            ErrorCode::AccountMigrationAlreadyRunning => {
                "Для аккаунта уже идёт экспорт или импорт. Дождитесь завершения."
            }
            ErrorCode::InstanceMigrationLimitExceeded => {
                "На инстансе уже идут десять переносов. Повторите позже."
            }
            ErrorCode::AccountArchiveInvalid => "Проверьте файл архива и ключ из уведомления.",
            ErrorCode::AccountArchiveTooLarge => {
                "Архив аккаунта или распакованные данные превышают 10 МиБ."
            }
            ErrorCode::AccountArchiveUnavailable => {
                "Не удалось отправить ключ экспорта в личные уведомления."
            }
            ErrorCode::UnitEnvOverrideInvalid => {
                "Нужен полный .env с целевого инстанса для этой версии аппарата."
            }
            ErrorCode::OperationTaskCooldown => {
                "Это действие недавно уже выполнялось. Подождите и повторите."
            }
            ErrorCode::OperationTaskNotFound => "Задача не найдена.",
            ErrorCode::PaginationOffset => "Смещение списка не может быть отрицательным.",
            ErrorCode::PaginationLimitNegative => "Размер страницы не может быть отрицательным.",
            ErrorCode::PaginationLimitTooLarge => "Размер страницы больше, чем разрешает инстанс.",
            ErrorCode::PeerNotFound => "Пир не найден.",
            ErrorCode::PeerUrlExists => "Такой пир уже добавлен.",
            ErrorCode::PeerUrlScheme => "Адрес пира должен начинаться с http или https.",
            ErrorCode::PeerUrlHost => "В адресе пира нет хоста.",
            ErrorCode::PeerUrlQuery => "В адресе пира не должно быть параметров после «?» и «#».",
            ErrorCode::PeerUrlCredentials => "В адресе пира не должно быть логина и пароля.",
            ErrorCode::PeerUrlEndpoint => {
                "Введите домен инстанса, например https://instance.example."
            }
            ErrorCode::PeerTrustStatusInvalid => "Пира можно только доверить или заблокировать.",
            ErrorCode::PeerCollectionTrust => {
                "Данные собираются только с доверенных пиров. Сначала доверьте этот."
            }
            ErrorCode::PeerCollectionFailed => "Не удалось собрать данные с пира.",
            ErrorCode::PeerResponseTooLarge => "Ответ пира больше допустимого размера.",
            ErrorCode::PermissionAgentTypeInvalid => "Такого типа доступа не существует.",
            ErrorCode::PermissionResourceTypeInvalid => "Такого типа ресурса не существует.",
            ErrorCode::PermissionExists => "Этот доступ уже выдан.",
            ErrorCode::PermissionSelfAccess => "Доступ ресурса к самому себе убрать нельзя.",
            ErrorCode::PermissionCreatorAccess => {
                "Доступ создателя к своему ресурсу убрать нельзя."
            }
            ErrorCode::PermissionUnitChildIo => {
                "Доступ юнита к его собственным узлам убрать нельзя."
            }
            ErrorCode::PermissionNotFound => "Доступ не найден.",
            ErrorCode::PermissionAgentUuidInvalid => "Идентификатор получателя доступа неверен.",
            ErrorCode::PermissionResourceUuidInvalid => "Идентификатор ресурса неверен.",
            ErrorCode::RepoUrlExists => "Репозиторий с таким адресом уже добавлен.",
            ErrorCode::RepoIsPublic => "Репозиторий публичный: токен для него не нужен.",
            ErrorCode::RepoPlatformUnsupported => {
                "Эта Git-платформа не поддерживается. Выберите из списка."
            }
            ErrorCode::RepoSyncFailed => {
                "Синхронизация не удалась. Проверьте адрес и токен репозитория."
            }
            ErrorCode::RepoUrlInvalid => {
                "Адрес репозитория неверен. Он должен оканчиваться на .git и начинаться с http или https."
            }
            ErrorCode::RepoCredentialsInvalid => "Токен репозитория не подошёл.",
            ErrorCode::RepoPublic => "Репозиторий публичный: токен для него не нужен.",
            ErrorCode::RepoCredentialsMissing => "Токена для репозитория нет. Добавьте его.",
            ErrorCode::RepoNoValidCredentials => {
                "Ни один токен не подошёл репозиторию. Проверьте их срок и права."
            }
            ErrorCode::RepoSyncTooSoon => "Синхронизация недавно уже была. Подождите и повторите.",
            ErrorCode::RepoUserNoCredentials => "У вас нет токена для этого репозитория.",
            ErrorCode::RepoCredentialsError => {
                "Токен не работает: проверка завершилась ошибкой. Проверьте его права."
            }
            ErrorCode::RepoCredentialsNotVerified => {
                "Токен ещё не проверен. Проверьте его и повторите."
            }
            ErrorCode::RepoNotFound => "Репозиторий не найден.",
            ErrorCode::RepoHasUnits => "К репозиторию привязаны юниты. Сначала удалите их.",
            ErrorCode::RepoReleasesMissing => {
                "У репозитория нет релизов. Создайте релиз с тегом и повторите."
            }
            ErrorCode::RepoReleasesJsonInvalid => "Список релизов не читается как JSON.",
            ErrorCode::RepoCredentialsJsonInvalid => "Учётные данные не читаются как JSON.",
            ErrorCode::RepoPrivateRepoJsonInvalid => {
                "Данные приватного репозитория не читаются как JSON."
            }
            ErrorCode::RepoCreationBlocked => {
                "На этом инстансе запрещено создавать аппараты из выбранного репозитория."
            }
            ErrorCode::RepoUuidInvalid => "Идентификатор репозитория записан неверно.",
            ErrorCode::UnitNotFound => "Юнит не найден.",
            ErrorCode::UnitNameInvalid => {
                "Имя должно быть от 4 до 20 символов: латинские буквы, цифры и _ - ."
            }
            ErrorCode::UnitAutoupdateTagsOnly => {
                "Скомпилированный юнит автоматически обновляется только до тегов."
            }
            ErrorCode::UnitManualUpdateBranchCommit => {
                "Для ручного обновления нужно выбрать ветку и коммит."
            }
            ErrorCode::UnitWbitsInvalid => "Такого значения сжатия (wbits) нет.",
            ErrorCode::UnitLevelInvalid => "Такого уровня сжатия нет.",
            ErrorCode::UnitVisibilityParentBelowChild => {
                "Видимость топика ограничена настройками аппарата. Чтобы расширить доступ к топику, сначала измените видимость аппарата."
            }
            ErrorCode::UnitNameNotUnique => "Юнит с таким именем уже есть.",
            ErrorCode::UnitUpdatePreviewManualOnly => {
                "Предпросмотр доступен при ручном обновлении прошивки."
            }
            ErrorCode::UnitUuidInvalid => "Идентификатор юнита записан неверно.",
            ErrorCode::UnitIoNotFound => "Узел не найден.",
            ErrorCode::UnitIoNotInput => "Этот узел не вход.",
            ErrorCode::UnitIoNotOutput => "Этот узел не выход.",
            ErrorCode::UnitIoStateJsonInvalid => "Значение узла не читается как JSON.",
            ErrorCode::UnitIoStateInvalid => "Значение не соответствует контракту топика.",
            ErrorCode::UnitIoUuidInvalid => "Идентификатор узла записан неверно.",
            ErrorCode::UnitIoInputUuidInvalid => "Идентификатор входа записан неверно.",
            ErrorCode::UnitIoOutputUuidInvalid => "Идентификатор выхода записан неверно.",
            ErrorCode::UnitIoSignalNotFound => "Сигнал не найден.",
            ErrorCode::UnitIoSignalReadOnly => "У этого входа фиксированный сигнал.",
            ErrorCode::UnitIoSignalNameInvalid => "Введите корректное название сигнала.",
            ErrorCode::UserNotFound => "Пользователь не найден.",
            ErrorCode::UserLoginInvalid => {
                "Логин должен быть от 4 до 20 символов: латинские буквы, цифры и _ - ."
            }
            ErrorCode::UserTelegramAlreadyLinked => "Этот Telegram уже привязан к аккаунту.",
            ErrorCode::UserPublicKeyNotUnique => {
                "Пользователь с таким ключом уже есть. Войдите вместо регистрации."
            }
            ErrorCode::BillingPaused => {
                "Обработка сообщений приостановлена. Проверьте доступный баланс, суточный лимит и статус калибровки."
            }
            ErrorCode::RegistrationClosed => "Регистрация на этом инстансе закрыта.",
            ErrorCode::UserCountLimit => "На инстансе достигнут предел числа пользователей.",
            ErrorCode::UserPublicKeyInvalid => "Открытый ключ записан неверно.",
            ErrorCode::UserPublicKeyHashInvalid => "Хеш открытого ключа записан неверно.",
            ErrorCode::UserVerificationCodeNotFound => {
                "Код подтверждения не найден: он устарел или уже использован."
            }
            ErrorCode::UserUuidInvalid => "Идентификатор пользователя записан неверно.",
            ErrorCode::UserLanguageInvalid => "Выберите русский или английский язык интерфейса.",
            ErrorCode::UserTimeZoneInvalid => "Выберите часовой пояс из списка в профиле.",
            ErrorCode::UserFontInvalid => "Выберите шрифт из списка в профиле.",
            ErrorCode::UserEthereumAddressInvalid => "Укажите действительный адрес Ethereum.",
            ErrorCode::UserEthereumAlreadyBound => {
                "Кошелёк уже привязан или текущий адрес изменился. Обновите баланс."
            }
        }
    }
}
