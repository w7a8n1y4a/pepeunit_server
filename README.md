# Pepeunit Backend

<div align="center">
    <img align="center" src="https://pepeunit.com/images/pepeunit-og.jpg"  width="640" height="320">
</div>

Backend Pepeunit REST API, MQTT, Telegram Bot и [DataPipe](https://pepeunit.com/library/docs?doc=deployment/dependencies/datapipe).

Работает на `FastAPI`, `PostgreSQL`, `ClickHouse`, `Redis` и `EMQX`. Команды: `make help`.

## Тестирование

| Команда | Что проверяет |
| --- | --- |
| `make test-module` | Правила сущностей и отдельные решения use case без внешних сервисов |
| `make test-integration` | Use case с реальными адаптерами и запись DataPipe в ClickHouse. Docker Compose поднимает отдельные PostgreSQL, Redis и ClickHouse для прогона |
| `make test-api-e2e` | Публичные HTTP и MQTT сценарии на запущенном инстансе из `.env`. Owner может запустить этот набор из инстанса |

Все три набора обязательны в CI. Для новых веток и merge request CI
поднимает тестовый инстанс из проверяемого кода. Сценарий массового
обновления прошивок требует одноразового инстанса. Для локального
прогона этого сценария используйте
`bash tests/run-isolated.sh api-e2e isolated`.

Для локального pre-commit при первой настройке скопируйте
`.pre-commit-config.example.yaml` в `.pre-commit-config.yaml` и выполните
`uv run --locked --extra dev pre-commit install`. Перед коммитом hook
запускает `make test-module`.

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
