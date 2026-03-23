# go-kafka-example

Event-driven сервис на Go для обработки пользовательских событий. Producer принимает события по HTTP и публикует в Kafka, Consumer читает из Kafka и сохраняет агрегированные результаты в PostgreSQL.

## Архитектура

**Producer** — HTTP API:

- `POST /events` — публикация события в Kafka
- `GET /users/:user_id/summaries` — агрегированная статистика по пользователю
- `GET /healthz` — health check
- `GET /swagger/` — документация

**Consumer** — фоновый воркер, читает события из Kafka и записывает в две таблицы:

- `events` — каждое отдельное событие
- `event_summaries` — счётчик событий по типу на пользователя (UPSERT)

**Типы событий:** `page_view`, `click`, `purchase`, `signup`, `login`

## Запуск

```bash
cp .env.example .env
make docker-up
`
```
