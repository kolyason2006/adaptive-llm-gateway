# Протокол испытаний прототипа

Испытания относятся к исходному стенду с имитаторами и раздельными токенами. Текущий запуск описан в [README](../README.md).

Испытания проведены 11 ноября 2026 года. Для каждого прогона использовались свежие экземпляры шлюза и двух имитаторов одной модели. Режим нагрузки использует задержку 100 мс у каждого имитатора.

## Воспроизведение

```bash
go vet ./...
go test -race -count=1 ./...
./scripts/test-stand.sh native
./scripts/test-stand.sh compose
```

Нагрузочная утилита запускает десять параллельных клиентов по двадцать запросов. Время HTTP-вызова измеряется на клиенте. Из него вычитается значение `Server-Timing: upstream;dur=…`, которое содержит длительность попыток на стороне шлюза. Для p95 берётся 190-й элемент отсортированной выборки из 200 измерений. Время готовности измеряется с начала запуска уже собранных сервисов.

## Проверки ядра

| Проверка | Критерий |
|---|---|
| Первичные пробы, счётчик нагрузки, чередование, EWMA | Первые запросы измеряют оба сервера, затем учитываются загрузка и задержка. Обновление при 50 и 100 мс даёт 60 мс |
| Параллельный доступ | Десять одновременных запросов при холодном старте резервируют по пять попыток на каждом сервере и освобождают счётчики |
| Авторизация, UTF-8, валидация | API возвращает 400, 401 и 413 при ошибках. Тело размером ровно 256 КиБ принимается. В метрики допускается токен администратора |
| История, имена моделей и журнал | История сохраняется, сервер получает своё имя модели и свой ключ. Секреты и текст не попадают в записи о попытках |
| Ошибки и повтор | После 429, 5xx, ошибки соединения или тайм-аута возможна одна попытка на другом сервере. Некорректный ответ даёт 502 |
| Общий срок | Две попытки с настроенным лимитом 6 с укладываются в общий срок около 10 с и возвращают 504 |
| Исключение и восстановление | Два временных отказа подряд запускают паузу. Шлюз допускает только одну пробу одновременно, а неудачная проба запускает новую паузу |
| Все серверы исключены | HTTP 503 без новых попыток к серверам модели |
| Некорректная конфигурация | Шлюз завершает запуск с диагностикой до открытия порта |

## Фактические результаты

`go vet ./...` и `go test -race -count=1 ./...` прошли. Сквозные испытания повторены из каталога поставки.

### Нативный запуск на macOS arm64

```text
Invalid configuration rejected before listening
Running load on native
Stand ready after 4 s (whole seconds)
200/200 successful, concurrency 10, p95 total 103.151 ms, p95 overhead 1.389 ms (limit 100 ms)
mock-a: 100 requests, EWMA 101.530 ms
mock-b: 100 requests, EWMA 101.552 ms
Running recovery on native
Stand ready after 0 s (whole seconds)
Two failures on mock-a, then cooldown. All three client requests succeeded via mock-b.
After 10 s, one probe succeeded and mock-a returned to available.
HTTPS readiness and authorized model list verified with certificate validation
```

### Docker Compose на Linux arm64

```text
linux/aarch64, Docker 29.2.1, CPUs 10, RAM 8217059328 bytes
Docker Compose version v5.1.0
Invalid configuration rejected before listening
Running load on compose
Stand ready after 3 s (whole seconds)
200/200 successful, concurrency 10, p95 total 109.894 ms, p95 overhead 4.633 ms (limit 100 ms)
mock-a: 100 requests, EWMA 101.908 ms
mock-b: 100 requests, EWMA 102.023 ms
Running recovery on compose
Stand ready after 2 s (whole seconds)
Two failures on mock-a, then cooldown. All three client requests succeeded via mock-b.
After 10 s, one probe succeeded and mock-a returned to available.
```

Сквозные проверки использовали локальные имитаторы. Отдельный прогон на машине с минимальной конфигурацией 2 ядра и 2 ГиБ ОЗУ не выполнялся.
