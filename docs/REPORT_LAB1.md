# Лабораторна робота 1. Проєктування і розгортання CRUD-сервісу
**Варіант:** 11. Черга на планову операцію, ресурс `/surgery-queue`.

| Параметр варіанта | Значення |
|---|---|
| Обовʼязкові поля | код пацієнта, вид втручання, пріоритет, дата постановки в чергу, очікувана дата, статус |
| Фільтр у переліку | за пріоритетом |
| Правило валідації | пріоритет від 1 до 5, очікувана дата не раніша за дату постановки |
| Базовий образ фінальної стадії | `debian:12-slim` |
| Ліміти контейнера сервісу | 1 CPU, 768 МБ |
| Додаткова вимога | процес від непривілейованого користувача з фіксованим uid |

**Стек:** Python 3.11 (системний пакет `python3` з Debian 12), FastAPI, Uvicorn, SQLAlchemy 2 (async) + asyncpg, Pydantic 2, PostgreSQL 16, nginx 1.27.

> **Стан виконання.** Виконано етапи 1–4 (проєктування, сервіс, образ, стенд). Код ще не запускався. Етапи 5–9 (навантаження, дві репліки, розрахунки, перевірка додаткової вимоги, повний цикл перевірки) не виконувались. Пункти звіту, що потребують вимірювань, позначено _TODO: виміряти_.

## Запуск

```bash
cp .env.example .env            # задати POSTGRES_PASSWORD
docker compose up -d --build                 # один вебінстанс
docker compose up -d --build --scale web=2   # два вебінстанси, без правок у файлах
curl http://localhost:8080/healthz
```

Структура репозиторію:

```
app/                 код сервісу (FastAPI)
  api/v1/endpoints/  тонкі роутери: surgery_queue.py, health.py
  services/          фасади (*Interface) і процесори (*Processor)
  schemas/ models/   Pydantic-схеми і ORM-модель
  core/              конфігурація, підключення до БД, логери
  exceptions/        AppException і обробники помилок → JSON
constants.py         ліміти пагінації, межі пріоритету, параметри пулу
db/init/001_schema.sql  схема таблиці, накочується автоматично
Dockerfile, .dockerignore, docker-compose.yml, nginx/nginx.conf, .env.example
```

---

## Етап 1. Проєктування

### 1. Схема таблиці `surgery_queue`

| Поле | Тип | Обовʼязковість | Обмеження / індекс | Чому такий тип |
|---|---|---|---|---|
| `id` | `BIGINT GENERATED ALWAYS AS IDENTITY` | так | PRIMARY KEY | Ідентифікатор генерує база. `ALWAYS` не дає клієнту чи коду підставити свій id. `BIGINT`, щоб не впертися в межу при масових вставках під навантаженням. |
| `patient_code` | `VARCHAR(32)` | так | — | Знеособлений код. Це рядок, а не число, бо коди можуть мати префікси й провідні нулі. 32 символи вистачає для UUID без дефісів. |
| `procedure_type` | `VARCHAR(200)` | так | — | Назва або код втручання вільним текстом з розумною верхньою межею. |
| `priority` | `SMALLINT` | так | `CHECK (priority BETWEEN 1 AND 5)`; індекс `(priority, id)` | Діапазон 1–5, тож 2 байти досить. Складений індекс обслуговує і фільтр, і сортування `ORDER BY id` при пагінації. |
| `queued_on` | `DATE` | так | — | Потрібна лише дата, без часу й часового поясу. |
| `expected_on` | `DATE` | так | `CHECK (expected_on >= queued_on)` | Те саме. Правило варіанта продубльовано на рівні бази. |
| `status` | `VARCHAR(20)` | так | `CHECK (status IN ('waiting','scheduled','done','cancelled'))` | Замість `ENUM` узято `CHECK`: перелік легше змінити без `ALTER TYPE`. |

Перевірки в базі дублюють валідацію сервісу. Некоректні дані відсікаються ще в сервісі з кодом 400 і до бази не доходять. Обмеження в базі страхують від даних, внесених в обхід сервісу.

Повний текст схеми лежить у `db/init/001_schema.sql`:

```sql
CREATE TABLE IF NOT EXISTS surgery_queue (
    id             BIGINT       GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    patient_code   VARCHAR(32)  NOT NULL,
    procedure_type VARCHAR(200) NOT NULL,
    priority       SMALLINT     NOT NULL,
    queued_on      DATE         NOT NULL,
    expected_on    DATE         NOT NULL,
    status         VARCHAR(20)  NOT NULL,
    CONSTRAINT surgery_queue_priority_chk CHECK (priority BETWEEN 1 AND 5),
    CONSTRAINT surgery_queue_dates_chk CHECK (expected_on >= queued_on),
    CONSTRAINT surgery_queue_status_chk CHECK (status IN ('waiting', 'scheduled', 'done', 'cancelled'))
);
CREATE INDEX IF NOT EXISTS ix_surgery_queue_priority_id ON surgery_queue (priority, id);
```

### 2. Спроєктоване API

Тіло запису (вхід для POST і PUT):

```json
{
  "patient_code": "P-000123",
  "procedure_type": "Ендопротезування кульшового суглоба",
  "priority": 2,
  "queued_on": "2026-11-01",
  "expected_on": "2026-12-15",
  "status": "waiting"
}
```

Відповідь із записом містить ті самі поля і `"id": 1`. Поле `id` у тілі запиту заборонене: невідоме поле дає 400.

Формат помилки валідації (400):

```json
{"detail": [{"field": "expected_on", "error": "Очікувана дата не може бути ранішою за дату постановки в чергу"}]}
```

Інші помилки мають формат `{"detail": "<повідомлення>"}`.

| Ендпоінт | Метод | Тіло запиту | Тіло відповіді | Успіх | Помилки |
|---|---|---|---|---|---|
| `/surgery-queue` | POST | запис без `id` | створений запис з `id` | 201 | 400: відсутнє або невідоме поле, неправильний тип, пріоритет поза 1–5, `expected_on < queued_on`, статус не з переліку, порожній рядок, некоректний JSON. 503: база недоступна. |
| `/surgery-queue?limit=&offset=&priority=` | GET | — | `{"items": [...], "total": N, "limit": L, "offset": O}` | 200 | 400: `limit` поза 1–100, `offset < 0`, `priority` поза 1–5 або не число. 503 |
| `/surgery-queue/{id}` | GET | — | запис | 200 | 404: немає запису. 400: `id` не є додатним цілим. 503 |
| `/surgery-queue/{id}` | PUT | повний запис без `id` | оновлений запис | 200 | 404: немає запису. 400: як для POST або некоректний `id`. 503 |
| `/surgery-queue/{id}` | DELETE | — | порожнє | 204 | 404: немає запису, зокрема при повторному DELETE. 400: некоректний `id`. 503 |
| `/healthz` | GET | — | `{"status": "ok", "database": "ok"}` | 200 | 503: база недоступна (виконується `SELECT 1`). |

Пагінація: `limit` за замовчуванням 20, верхня межа 100, `offset` за замовчуванням 0. Сортування за `id` за зростанням, тож порядок між сторінками стабільний. Без `priority` перелік повертає всі записи з урахуванням пагінації.

Код 409 не використовується, бо в сутності немає поля з вимогою унікальності.

---

## Етап 2. Сервіс

Сервіс побудовано за шаблоном «фасад»:

- `app/api/v1/endpoints/surgery_queue.py` містить тонкі роутери. Вони лише викликають метод сервісу.
- `SurgeryQueueInterface` (`app/services/surgery_queue/surgery_queue_interface.py`) — фасад фічі. Він перетворює «запис не знайдено» на 404 (`NotFoundError`).
- `SurgeryQueueDBInterface` повертає Pydantic-схеми. Методи запису обгорнуто декоратором `nested_db_request`: savepoint плюс commit.
- `SurgeryQueueDBProcessor` містить лише SQLAlchemy-запити: `get`, `select` + `count`, `delete … RETURNING id`.
- `HealthInterface` відповідає за `/healthz`: `SELECT 1`, а в разі помилки 503.

Валідація (`app/schemas/surgery_queue.py`):

- `priority` — строго ціле число (`StrictInt`, тож `"3"` і `3.5` відхиляються) в межах 1–5;
- `expected_on >= queued_on`, помилка привʼязана до поля `expected_on`;
- `status` береться лише з переліку `waiting`, `scheduled`, `done`, `cancelled`;
- рядки обрізаються від пробілів і не можуть бути порожніми, довжина обмежена як у схемі БД;
- невідомі поля, зокрема `id`, заборонено.

Обробник `RequestValidationError` (`app/exceptions/handlers.py`) повертає 400 замість стандартного 422 з FastAPI. Повідомлення українською із зазначенням поля. Помилки підключення до бази (`OperationalError`, `InterfaceError`, `OSError`) перетворюються на 503, а не 500.

Стан у памʼяті процесу не зберігається: усі дані лежать у PostgreSQL. Пул зʼєднань: `pool_size=10`, `max_overflow=0`, `pool_pre_ping=True`, тож після перезапуску бази зʼєднання відновлюються автоматично.

Локальна перевірка з базою в контейнері: _TODO: виконати_. Код поки перевірено лише статично (`py_compile`).

---

## Етап 3. Образ

Збірка багатоетапна:

1. **Стадія `builder`** (`debian:12-slim`): встановлюються `python3` і `python3-venv`, створюється venv `/opt/venv`, туди ставляться залежності з `requirements.txt`. Наприкінці з venv видаляються `pip` і `setuptools`. Компілятор не потрібен, бо всі залежності мають готові wheel-и для CPython 3.11 / manylinux.
2. **Фінальна стадія** (`debian:12-slim`, як вимагає варіант): лише runtime-пакет `python3` без `pip`, `venv` і засобів збірки. Сюди копіюються готовий `/opt/venv` і код.

Venv переноситься між стадіями коректно, бо інтерпретатор в обох лежить за тим самим шляхом `/usr/bin/python3`. Python 3.11 узято тому, що це версія, яку постачає Debian 12. Код сумісний з 3.11.

Процес працює від користувача `app` з фіксованими `uid=10001` і `gid=10001` (`USER 10001:10001`). `CMD` записано в exec-формі, тож сигнали отримує саме процес сервісу. Пароль до бази в образ не потрапляє: `.env` виключено в `.dockerignore`, а значення передаються лише змінними середовища під час запуску.

Розмір фінального образу: _TODO: виміряти_ (`docker image ls surgery-queue-web`).

### 3. Повний текст Dockerfile

```dockerfile
# syntax=docker/dockerfile:1

# ---------- build stage: venv with dependencies ----------
FROM debian:12-slim AS builder
RUN apt-get update \
 && apt-get install -y --no-install-recommends python3 python3-venv \
 && rm -rf /var/lib/apt/lists/*
RUN python3 -m venv /opt/venv
ENV PATH=/opt/venv/bin:$PATH \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1
COPY requirements.txt /tmp/requirements.txt
RUN pip install -r /tmp/requirements.txt \
 && pip uninstall -y pip setuptools

# ---------- final stage: runtime only ----------
FROM debian:12-slim
RUN apt-get update \
 && apt-get install -y --no-install-recommends python3 \
 && rm -rf /var/lib/apt/lists/* \
 && groupadd --gid 10001 app \
 && useradd --uid 10001 --gid 10001 --no-create-home --shell /usr/sbin/nologin app
ENV PATH=/opt/venv/bin:$PATH \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1
WORKDIR /srv
COPY --from=builder /opt/venv /opt/venv
COPY constants.py ./
COPY app ./app
USER 10001:10001
EXPOSE 8000
CMD ["python", "-m", "app.main", "--host", "0.0.0.0", "--port", "8000"]
```

### Повний текст .dockerignore

```
.git
.gitignore
.idea
.venv
.claude
.codegraph
graphify-out
.env
docs
db
nginx
logs
**/__pycache__
**/*.pyc
Dockerfile
docker-compose.yml
```

---

## Етап 4. Стенд

Склад стенду:

- **`db`** — `postgres:16-alpine`.
  - Іменований том `pgdata` під дані.
  - Схема накочується автоматично: `./db/init` монтується в `/docker-entrypoint-initdb.d` і застосовується під час першого старту з порожнім томом.
  - Healthcheck `pg_isready -h 127.0.0.1`. Перевірка йде через TCP, бо під час initdb сервер слухає лише unix-сокет, і перевірка через сокет дала б хибне «готово» до накочування схеми.
  - Порт на хост не публікується.
- **`web`** — образ сервісу.
  - Не публікує портів і не має `container_name`, тому масштабується параметром `--scale web=N`.
  - Стартує лише після `db: service_healthy`.
  - Ліміти за варіантом: `cpus: "1.0"`, `memory: 768M`.
  - Healthcheck — Python-однорядок з `urllib`, що звертається до `/healthz`.
- **`lb`** — `nginx:1.27.5-alpine`, єдина точка входу, порт `${LB_PORT:-8080}:80`.
  - Стартує після `web: service_healthy`, тож запит у перші секунди після `up` отримує відповідь, а не помилку підключення.
  - Upstream `server web:8000 resolve` разом з `resolver 127.0.0.11 valid=5s` перерезолвлює імʼя `web` через вбудований DNS Docker і розподіляє запити між усіма репліками по колу.
  - У журнал доступу пишеться `$upstream_addr` для підтвердження розподілу на етапі 6.
  - Ендпоінт `/noop` (204) відповідає без звернення до web і потрібен для перевірки межі генератора.
- **Мережа** `backend`: web звертається до бази за іменем сервісу `db`.
- **Пароль** передається через `env_file: .env`. У `docker-compose.yml` пароля немає, `.env` не комітиться, у репозиторії лежить `.env.example`.

### Повний текст docker-compose.yml

```yaml
name: surgery-queue

services:
  db:
    image: postgres:16-alpine
    env_file: .env
    volumes:
      - pgdata:/var/lib/postgresql/data
      - ./db/init:/docker-entrypoint-initdb.d:ro
    healthcheck:
      # TCP check: during initdb the server listens on the unix socket only.
      test: ["CMD-SHELL", "pg_isready -h 127.0.0.1 -U \"$$POSTGRES_USER\" -d \"$$POSTGRES_DB\""]
      interval: 2s
      timeout: 3s
      retries: 30
      start_period: 5s
    networks:
      - backend

  web:
    build: .
    image: surgery-queue-web:latest
    env_file: .env
    depends_on:
      db:
        condition: service_healthy
    deploy:
      resources:
        limits:
          cpus: "1.0"
          memory: 768M
    healthcheck:
      test: ["CMD", "python", "-c", "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/healthz', timeout=2)"]
      interval: 5s
      timeout: 3s
      retries: 10
      start_period: 5s
    networks:
      - backend

  lb:
    image: nginx:1.27.5-alpine
    ports:
      - "${LB_PORT:-8080}:80"
    volumes:
      - ./nginx/nginx.conf:/etc/nginx/nginx.conf:ro
    depends_on:
      web:
        condition: service_healthy
    networks:
      - backend

volumes:
  pgdata:

networks:
  backend:
```

`.env.example`:

```
POSTGRES_HOST=db
POSTGRES_PORT=5432
POSTGRES_DB=surgery
POSTGRES_USER=surgery
POSTGRES_PASSWORD=change-me
LB_PORT=8080
```

---

## 4. Розмір образу і час до першої відповіді

| Величина | Значення |
|---|---|
| Розмір фінального образу, МБ | _TODO: виміряти_ |
| Медіана часу від `docker compose up` до першої відповіді 200 на `/healthz` (3 повтори, образи зібрані, томи порожні) | _TODO: виміряти_ |

## 5. Вимірювання під навантаженням

_TODO: етап 5 не виконано._ Потрібні генератор із відкритим контуром, сценарій `GET /surgery-queue/{id}` по 100 попередньо занесених записах і рівні 10, 100 і 500 запитів за секунду. Генератор треба перевірити окремо на `/noop`.

| Інстанси | Задана, req/s | Досягнута, req/s | p50, мс | p95, мс | p99, мс | Не 2xx, % |
|---|---|---|---|---|---|---|
| 1 | 10 | | | | | |
| 1 | 100 | | | | | |
| 1 | 500 | | | | | |
| 2 | 10 | | | | | |
| 2 | 100 | | | | | |
| 2 | 500 | | | | | |

## 6. Підтвердження розподілу запитів між двома інстансами

_TODO: етап 6 не виконано._ Розподіл перевірятиметься підрахунком `upstream=` у журналі nginx: `docker compose logs lb | grep -o 'upstream=[^ ]*' | sort | uniq -c`.

## 7. Висновок про межу пропускної здатності

_TODO: потребує результатів етапів 5–6._

## 8. Розрахунки (Карп-Флатт, закон Літтла, закритий контур)

_TODO: потребує результатів етапів 5–6._

## 9. Журнал перевірки

_TODO: етап 9 не виконано._ Запланована послідовність:

1. `POST /surgery-queue`, очікується 201 з `id`.
2. `GET /surgery-queue?priority=2`, очікується 200 і запис у `items`.
3. `GET /surgery-queue/{id}`, очікується 200.
4. `PUT /surgery-queue/{id}`, очікується 200.
5. `DELETE /surgery-queue/{id}`, очікується 204.
6. Повторний `DELETE`, очікується 404.
7. `docker compose down` і `up`: записи на місці.
8. `docker compose down -v` і `up`: база порожня, стенд піднімається без помилок.

## 10. Додаткова вимога варіанта: непривілейований користувач з фіксованим uid

Реалізацію закладено в образ. У фінальній стадії створюються група і користувач `app` з `gid=10001` і `uid=10001`, далі йде `USER 10001:10001`. Uid задано числом, тож Kubernetes і `runAsNonRoot` можуть перевірити його без читання `/etc/passwd`. Каталоги `/srv` і `/opt/venv` належать root і доступні процесу лише для читання.

Підтвердження: _TODO: виконати_.

```bash
docker compose exec web id      # should return uid=10001(app) gid=10001(app) groups=10001(app)
docker compose exec web ps -o user,pid,cmd 1 2>/dev/null || docker top $(docker compose ps -q web | head -n1)
```

## 11. Відкинуті рішення

1. **Фінальний образ `python:3.12-slim`.** Відкинуто, бо варіант вимагає `debian:12-slim`. Python узято з пакета Debian, а venv переноситься з builder-стадії на тій самій базі, щоб шлях до інтерпретатора збігався.
2. **Окремий разовий контейнер міграції.** Він дає версіонування схеми, але для однієї таблиці в цьому варіанті це зайвий сервіс і зайва залежність запуску. Достатньо `docker-entrypoint-initdb.d`, яка гарантовано виконується на порожньому томі.
3. **Alembic замість SQL-файла.** Відкинуто з тієї ж причини: одна статична таблиця, і міграції не потрібні.
4. **Статичний `upstream` у nginx без `resolve`.** Відкинуто, бо nginx резолвить імʼя лише під час старту, і після `--scale` нові репліки не отримували б трафіку. Варіант `proxy_pass` зі змінною теж відкинуто: він не дозволяє `keepalive` до upstream.
5. **Синхронний драйвер psycopg з потоками.** Відкинуто на користь asyncpg + async SQLAlchemy: один процес на інстанс обслуговує багато одночасних запитів без пулу потоків.
6. **`ENUM`-тип PostgreSQL для статусу.** Відкинуто на користь `CHECK`, бо зміна переліку не потребує `ALTER TYPE`.
7. **Healthcheck через `curl`.** Відкинуто, бо `curl` довелося б доставляти в образ. Python-однорядок використовує вже наявний інтерпретатор.

## 12. Використання генеративних моделей

Генеративну модель (Claude, Anthropic) використано на етапах 2–4. 
Вона написала SQL-схему, Dockerfile, .dockerignore, docker-compose.yml, конфігурацію nginx і чернетку цього звіту. 
Даний звіт також розширювався за допомогою claude і після формування чернетки. 

Що перевірено після моделі:

- узгодженість імен змінних середовища між `.env.example`, `docker-compose.yml` і `app/core/config.py`;
- структуру файлів конфігурацій;
- працездатність ендпоінтів;
- відповідність ORM-моделі SQL-схемі.
