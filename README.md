# Homework 07 — Apache Airflow

DAG для підрахунку медалей у MySQL із випадковим вибором гілки,
затримкою та перевіркою свіжості запису.

## Запуск

Середовище: Apache Airflow 2.11.2, Python 3.11, MySQL 8.4,
PostgreSQL 16 для метаданих Airflow.

```powershell
docker compose up -d --wait --wait-timeout 240
```

Airflow UI: http://localhost:8087
Локальний користувач: `admin`, пароль: `local_admin`.

DAG: `hw07_medal_counts_denys_kniaziev`.
Він запускається вручну через кнопку Trigger DAG.

## Задачі DAG

| Task | Оператор | Дія |
| --- | --- | --- |
| create_table | SQLExecuteQueryOperator | Створює medal_counts через IF NOT EXISTS |
| pick_medal | PythonOperator | Обирає Bronze, Silver або Gold через random.choice |
| pick_medal_task | BranchPythonOperator | Повертає ID потрібної гілки |
| calc_Bronze | SQLExecuteQueryOperator | Рахує Bronze та записує результат |
| calc_Silver | SQLExecuteQueryOperator | Рахує Silver та записує результат |
| calc_Gold | SQLExecuteQueryOperator | Рахує Gold та записує результат |
| generate_delay | PythonOperator | Викликає time.sleep(n) |
| check_for_correctness | SqlSensor | Перевіряє вік останнього запису |

Схема залежностей:

```text
create_table -> pick_medal -> pick_medal_task -> calc_Bronze --+
                                            -> calc_Silver --+-> generate_delay -> check_for_correctness
                                            -> calc_Gold ----+
```

Для SQL використано `SQLExecuteQueryOperator` — актуальний оператор
для MySQL замість застарілого `MySqlOperator`.

Після вибору виконується лише одна гілка; дві інші мають стан `skipped`.
Задача затримки використовує `none_failed_min_one_success`, тому пропущені
гілки не блокують продовження. Одночасно дозволений лише один запуск DAG.

## MySQL

Для локальної перевірки використано тестовий набір у
`mysql/init/01_fixture.sql`, який містить лише поля, потрібні цьому DAG.
Він створюється при першій ініціалізації MySQL volume.

| medal | Кількість |
| --- | ---: |
| Bronze | 3 |
| Silver | 4 |
| Gold | 5 |
| No medal | 1 |
| NULL | 1 |

Джерело: `olympic_dataset.athlete_event_results`.
Результат: `hw07_denys_kniaziev.medal_counts`.

Таблиця результатів має поля `id` (AUTO_INCREMENT PRIMARY KEY),
`medal_type`, `count` та `created_at`.
Підрахунок і запис виконуються одним `INSERT ... SELECT COUNT(*)`.
Час створення задає MySQL через `UTC_TIMESTAMP(6)`.

Airflow Connection `mysql_hw07` заданий у Compose.
Для іншого сервера потрібно створити MySQL Connection і вказати його ID
через `HW07_MYSQL_CONN_ID`. Схема з’єднання визначає базу для таблиці результатів.

## Затримка та сенсор

Параметри запуску:

- `delay_seconds`: за замовчуванням 5; для перевірки помилки — 35.
- `medal`: за замовчуванням `null`, тобто випадковий вибір.
  Bronze, Silver або Gold можна задати для відтворення конкретної гілки.

Сенсор вибирає найновіший запис за `created_at DESC, id DESC`.
Вік обчислюється в MySQL, тому і час запису, і поточний час беруться з одного сервера.

- `0 <= age <= 30` — успіх.
- `age > 30` або від’ємний вік — помилка.
- Відсутність запису також завершується помилкою.

Повторні спроби вимкнені. При застарілому записі сенсор завершується одразу,
оскільки очікування не зробить цей запис свіжішим.

## Перевірки

```powershell
# Вибір медалі, межі сенсора, sleep та структура DAG
docker compose exec -T airflow-scheduler python -m unittest discover -s /opt/airflow/tests -p test_dag.py -v

# П’ять справжніх запусків через Airflow Scheduler
docker compose exec -T -e RUN_AIRFLOW_INTEGRATION=1 airflow-scheduler python /opt/airflow/tests/test_runs.py
```

Інтеграційна перевірка використовує локальний тестовий набір,
додає п’ять записів і створює один очікувано невдалий DAG run.

| Сценарій | Медаль | Затримка | Count | Результат |
| --- | --- | ---: | ---: | --- |
| Випадковий вибір | Bronze | 5 с | 3 | success |
| Гілка Bronze | Bronze | 5 с | 3 | success |
| Гілка Silver | Silver | 5 с | 4 | success |
| Гілка Gold | Gold | 5 с | 5 | success |
| Застарілий запис | Gold | 35 с | 5 | failed — очікувано |

У сценарії 35 секунд сенсор зафіксував вік запису **37.101 секунди**.
Усі чотири модульні тести й інтеграційна перевірка пройшли.

[Документ з описом та скриншотами](ДЗ7_Denys_Kniaziev.docx)

- [Успішний DAG](screenshots/p1_dag_success.png).
- [DAG із затримкою 35 секунд](screenshots/p2_dag_stale.png).
- [Журнал сенсора](screenshots/p3_sensor_age.png).
- [Записані результати MySQL](screenshots/p4_mysql_results.png).

Зупинка зі збереженням баз: `docker compose down`.

Довідка: [MySQL-оператор](https://airflow.apache.org/docs/apache-airflow-providers-mysql/stable/operators.html),
[правила залежностей](https://airflow.apache.org/docs/apache-airflow/2.11.1/core-concepts/dags.html#trigger-rules).
