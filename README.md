# Распределённый брокер сообщений (учебный проект)

Три компонента на Go с файловым хранилищем и HTTP REST:

| Компонент | Порт | Назначение |
|-----------|------|------------|
| **Сервис-Брокер (СБ)** | `:8080` | Приём и хранение сообщений (append-only `.log`) |
| **Менеджер Очередей (МО)** | `:8081` | Offsets групп, ACK, `/status` |
| **SDK** | — | Библиотека для издателей и подписчиков |

## Архитектура

```
Издатель --SDK--> Брокер (запись в файл)
Подписчик --SDK--> Менеджер (poll/ack) --> Брокер (чтение)
```

- Сообщения хранятся в `data/broker/{topic}.log` (JSON-lines, append-only).
- Offsets групп — в `data/manager/registry.json`.
- В одной группе каждое сообщение выдаётся только одному подписчику (без дублей).
- Разные группы читают один топик независимо.

## Быстрый старт (локально)

### Linux / macOS / Git Bash

```bash
chmod +x scripts/*.sh
scripts/start.sh

# Отправить сообщение
./bin/publisher -topic demo -count 5

# Прочитать сообщения
./bin/subscriber -topic demo -group my-group -consumer c1 -once -limit 10

# Статус очередей
curl http://localhost:8081/status

scripts/stop.sh
```

### Windows (PowerShell)

```powershell
.\scripts\start.ps1

.\bin\publisher.exe -topic demo -count 5
.\bin\subscriber.exe -topic demo -group my-group -consumer c1 -once -limit 10
Invoke-RestMethod http://localhost:8081/status

.\scripts\stop.ps1
```

### Docker Compose

```bash
docker compose up --build -d

# Зарегистрировать брокер в менеджере (один раз)
curl -X POST http://localhost:8081/api/broker/register \
  -H "Content-Type: application/json" \
  -d '{"url":"http://broker:8080"}'
```

> При локальном запуске через `start.sh` регистрация выполняется автоматически.

## API

### Брокер (`:8080`)

| Метод | Путь | Описание |
|-------|------|----------|
| POST | `/api/publish` | `{"topic":"t","message":"..."}` → 200 OK |
| GET | `/api/messages?topic=t&from=0&limit=10` | Чтение с offset |
| GET | `/api/count?topic=t` | Количество сообщений |
| GET | `/health` | Проверка живости |

### Менеджер (`:8081`)

| Метод | Путь | Описание |
|-------|------|----------|
| POST | `/api/poll` | `{"topic","group_id","consumer_id","limit"}` |
| POST | `/api/ack` | `{"topic","group_id","consumer_id","offset"}` |
| POST | `/api/broker/register` | `{"url":"http://localhost:8080"}` |
| GET | `/status` | Брокеры, группы, заполненность топиков |
| GET | `/health` | Проверка живости |

## SDK (пример)

```go
pub := sdk.NewPublisher("http://localhost:8080")
offset, err := pub.Publish("orders", `{"id":1}`)

sub := sdk.NewSubscriber("http://localhost:8081", "orders", "group-1", "worker-1")
msgs, err := sub.Poll(10)
for _, m := range msgs {
    // обработка m.Payload
    sub.Ack(m.Offset)
}
```

## Демонстрация кейсов

```bash
scripts/demo_data_safety.sh      # 1000 msg + kill -9 брокера
scripts/demo_load_balancing.sh   # 2 подписчика, 10 msg
scripts/demo_restart_offset.sh   # продолжение с offset
scripts/demo_multiple_groups.sh  # группы A и B независимо
```

## Структура проекта

```
cmd/broker/          — Сервис-Брокер
cmd/manager/         — Менеджер Очередей
cmd/demo/publisher/  — CLI-издатель
cmd/demo/subscriber/ — CLI-подписчик
internal/broker/     — HTTP-сервер брокера
internal/manager/    — HTTP-сервер менеджера + registry
internal/storage/    — файловое хранилище
pkg/sdk/             — библиотека взаимодействия
scripts/             — запуск и демо
```

## Требования

- Go 1.22+
- Docker (опционально)
