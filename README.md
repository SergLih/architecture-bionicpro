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

### Результат работы DAG

![Результат работы DAG](./task2/dag.png)


[Добавлена имплементация для API для фактического сбора данных из ClickHouse.](./backend/)

### Результат сбора данных

Генерация и получение отчёта:

![Генерация и получение отчёта](./task2/get_reports.png)

![Содержимое отчёта](./task2/content_report.png)

## Полная очистка для пересборки проекта

```bash
docker compose down
docker compose down -v
docker system prune -af
```