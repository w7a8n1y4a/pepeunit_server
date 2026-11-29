# Pepeunit Backend

<div align="center">
    <img align="center" src="https://pepeunit.com/images/pepeunit-og.jpg"  width="640" height="320">
</div>

Backend Pepeunit REST API, MQTT, Telegram Bot и [DataPipe](https://pepeunit.com/library/docs?doc=deployment/dependencies/datapipe).

Работает на `FastAPI`, `PostgreSQL`, `ClickHouse`, `Redis` и `EMQX`. Команды: `make help`.

## Документация

- [Развёртывание инстанса](https://pepeunit.com/library/docs?doc=deployment/docker/deploy)
- [Backend: зависимость](https://pepeunit.com/library/docs?doc=deployment/dependencies/backend)
- [Переменные окружения Backend](https://pepeunit.com/library/docs?doc=deployment/env-variables/backend)
- [Настройки инстанса](https://pepeunit.com/library/docs?doc=deployment/instance-settings)
- [Сущности](https://pepeunit.com/library/docs?doc=development-pepeunit/mechanics/entities)
- [Тесты](https://pepeunit.com/library/docs?doc=development-pepeunit/tests/module-test)
- [Вклад в проект](https://pepeunit.com/library/docs?doc=development-pepeunit/contribution)
- [Карта репозиториев](https://pepeunit.com/library/docs?doc=development-pepeunit/maps)

## Лицензия

[AGPL-3.0](LICENSE)

## API E2E

Run `make test-api-e2e` using the instance's existing environment. The suite
uses HTTP and MQTT and can target independent backend implementations.
See the [API E2E configuration and coverage](tests/api_e2e/README.md).
