# Pepeunit Backend

<div align="center">
    <img align="center" src="https://pepeunit.com/images/pepeunit-og.jpg"  width="640" height="320">
</div>

Backend Pepeunit REST API, MQTT, Telegram Bot и [DataPipe](https://pepeunit.com/library/docs?doc=deployment/dependencies/datapipe).

Backend использует PostgreSQL, ClickHouse, Redis и EMQX.
Для локальной сборки установите Cargo через rustup. Версия Rust закреплена
в `rust-toolchain.toml`.
`make install` загружает зафиксированные зависимости Cargo, а `make build`
собирает `bin/pepeunit`. `make start` и стандартный Docker-образ запускают REST
API, MQTT, DataPipe, Telegram и фоновые задачи в одном многопоточном процессе
Tokio. `bin/pepeunit set-owner <uuid>` назначает Owner существующей учётной записи.
Все команды перечислены в `make help`.

## Миграции

Для установки 1.6.0 создайте пустые базы PostgreSQL и ClickHouse. Укажите
`PU_POSTGRES_DATABASE_URL` и `PU_CLICKHOUSE_DATABASE_URL` в конфигурации
инстанса. При запуске сервера применяются все ожидающие миграции.

| Команда | Действие |
| --- | --- |
| `make migration-create NAME=add_measurements` | Создаёт файлы `.up.sql` и `.down.sql` с именем `YYYY_MM_DD_HH_MM_add_measurements` по UTC |
| `make migration-upgrade` | Применяет все ожидающие миграции по порядку |
| `make migration-rollback` | Откатывает последнюю применённую миграцию |

По умолчанию команды работают с обеими БД. Добавьте `DB=postgres` или
`DB=clickhouse`, чтобы выбрать одну. При откате обеих БД команда берёт
самый новый идентификатор и откатывает его в каждой БД, где он применён.
Команды применения и отката ClickHouse используют PostgreSQL для блокировки
параллельных запусков миграций.
Для ручного отката остановите сервер. При старте он применит ожидающие
миграции из того бинарника, который запускается.

Файлы миграций находятся в `migrations/postgresql/` и `migrations/clickhouse/`.
SQL встраивается в бинарник при сборке. Миграции учитываются по ID. Правки SQL
с тем же ID вступают в силу при следующем применении или откате этой версии.
PostgreSQL применяет каждую миграцию атомарно. ClickHouse хранит одну строку
на миграцию и обновляет её статус. После прерывания повторите команду в том
же направлении. ClickHouse запустит SQL с начала, поэтому скрипт должен
допускать повторное выполнение. Подходят, например, `ADD COLUMN IF NOT EXISTS`
и `DROP TABLE IF EXISTS`.

## Тестирование

| Команда | Что проверяет |
| --- | --- |
| `make test-module` | Правила сущностей и отдельные решения use case без внешних сервисов |
| `make test-integration` | Use case с реальными адаптерами, миграции и запись DataPipe в ClickHouse. Docker Compose поднимает отдельные PostgreSQL, Redis и ClickHouse для прогона |
| `make test-api-e2e` | Публичные HTTP и MQTT сценарии на запущенном инстансе из `.env`. Owner может запустить этот набор из инстанса |
| `bash tests/run-isolated.sh load` | Нагрузка на публичный REST и MQTT. MQTT-прогон создаёт юниты из рабочего Git-репозитория и проверяет сохранённые DataPipe-записи |

Все три набора обязательны в CI. Для новых веток и merge request CI
поднимает тестовый инстанс из проверяемого кода. `pepeunit serve` обслуживает
HTTP-запросы и обрабатывает MQTT-сообщения стенда. CI проверяет запуск E2E
через Owner API и публикацию результата. Сценарий массового
обновления прошивок требует одноразового инстанса. Для локального
прогона этого сценария используйте
`bash tests/run-isolated.sh api-e2e isolated`.

Для локальных проверок перед коммитом скопируйте
`.pre-commit-config.example.yaml` в `.pre-commit-config.yaml` и выполните
`pre-commit install`. Конфигурация запускает Rustfmt, Clippy и `make test-module`.
В CI граф зависимостей
Rust проверяется по RustSec, а Cargo.lock включён в проверку OSV.

Окно REST включает разгон и снижение нагрузки. Запросы, которые не успели
завершиться в окне, попадают в колонку `Cut off`.

Отчёт MQTT показывает отдельно подготовку, окно публикации, завершение работы
клиентов, проверку и очистку. Тест проверяет доставку в Message Processor,
считает успешные записи DataPipe, читает сохранённые значения через API и
проверяет типизированную пересылку Output → Input. Изолированный прогон
использует точный счётчик ClickHouse. Обычный прогон оценивает входящий поток
по окнам UnitIO и требует покрытия не ниже 99%.

Для `TimeWindow` и `NRecords` переменная `PU_TEST_LOAD_MQTT_MIN_STORED_RPS`
задаёт нижнюю границу успешных записей в ClickHouse за секунду публикации.
`TimeWindow` сохраняет историю на всё время проверки. Если задать
`PU_TEST_LOAD_MQTT_BUFFER_QOS0=1`, изолированный стенд включает буферизацию
QoS 0 и увеличивает очередь тестового EMQX.

## Документация

- [Развёртывание инстанса](https://pepeunit.com/library/docs?doc=deployment/docker/deploy)
- [Backend: зависимость](https://pepeunit.com/library/docs?doc=deployment/dependencies/backend)
- [Переменные окружения Backend](https://pepeunit.com/library/docs?doc=deployment/env-variables/backend)
- [Настройки инстанса](https://pepeunit.com/library/docs?doc=deployment/instance-settings)
- [Сущности](https://pepeunit.com/library/docs?doc=development-pepeunit/mechanics/entities)
- [Вклад в проект](https://pepeunit.com/library/docs?doc=development-pepeunit/contribution)
- [Карта репозиториев](https://pepeunit.com/library/docs?doc=development-pepeunit/maps)

## Лицензия

[AGPL-3.0](LICENSE)
