# architecture-bionicpro

## Запуск

```
docker compose up -d
```

## Задание 1

![Задание 1](./task1/BionicPRO_C4_to_be.png)

[Код в репозитории, реализующий PKCE flow](./frontend/src/App.tsx)

## Задание 2

![Задание 2](./task2/BionicPRO_C4_to_be.png)

[Код в репозитории, связаный с Airflow в отдельную папку.](./airflow/)

[Добавлена имплементация для API для фактического сбора данных из ClickHouse.](./backend/)

### Перед запуском работы DAG

Postgres:

![Данные в Postgres](./task2/screens/1_crm_db_init.png)

OLAP (ClickHouse):

![Данные в ClickHouse](./task2/screens/2_olap_db_init.png)

Проверим, что отчёт не выгрузить:

![Контейнеры без Airflow](./task2/screens/3_run_containers_before_dag.png)

![Загрузка отчёта перед DAG](./task2/screens/4_report_before_dag.png)

### Запуск работы DAG

![Результат работы DAG](./task2/screens/5_dag_new.png)

### Результат сбора данных

Проверим, что в ClickHouse всё заполнено:

![Данные в ClickHouse после DAG](./task2/screens/6_olap_report.png)

Генерация и получение отчёта:

![Генерация и получение отчёта](./task2/get_reports.png)

![Содержимое отчёта](./task2/content_report.png)

## Полная очистка для пересборки проекта

```bash
docker compose down
docker compose down -v
docker system prune -af
```