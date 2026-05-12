from datetime import datetime
import json
import logging
import os

from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.timetables.interval import CronDataIntervalTimetable
from hooks import CarsHook  
import pandas as pd
from sklearn.preprocessing import LabelEncoder

def _fetch_cars(conn_id: str, templates_dict: dict, batch_size: int = 1000, **_):
    logger = logging.getLogger(__name__)
    output_path = templates_dict["output_path"]

    logger.info("Fetching all cars from the API...")
    hook = CarsHook(conn_id=conn_id)
    cars = list(hook.get_cars(batch_size=batch_size))
    logger.info(f"Fetched {len(cars)} car records")

    output_dir = os.path.dirname(output_path)
    os.makedirs(output_dir, exist_ok=True)

    with open(output_path, "w") as f:
        json.dump(cars, f)

    logger.info(f"Saved cars to {output_path}")


def _clean_cars(**context):
    """Загружает сырой JSON, чистит его и сохраняет очищенную версию."""
    input_path = '/data/custom_hook/cars.json'
    output_path = '/data/cleaned/cars_cleaned.json'
    logger = logging.getLogger(__name__)

    logger.info(f"Загрузка сырых данных из {input_path}")
    with open(input_path, 'r') as f:
        cars_data = json.load(f)
    df = pd.DataFrame(cars_data)
    logger.info(f"Загружено {len(df)} записей")

    # Удаляем дубликаты
    initial_count = len(df)
    df.drop_duplicates(inplace=True)
    logger.info(f"Удалено дубликатов: {initial_count - len(df)}")

    # Удаляем строки с пропусками
    initial_count = len(df)
    df.dropna(inplace=True)
    logger.info(f"Удалено строк с пропусками: {initial_count - len(df)}")

    # Преобразуем категориальные признаки
    categorical_cols = ['Fuel_type', 'Transmission']
    for col in categorical_cols:
        if col in df.columns:
            le = LabelEncoder()
            df[col] = le.fit_transform(df[col].astype(str))
            logger.info(f"Колонка '{col}' преобразована в числовой формат")

    # Сохраняем очищенные данные
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    df.to_json(output_path, orient='records', indent=2)
    logger.info(f"Очищенные данные сохранены в {output_path}")


with DAG(
    dag_id="02_hook",
    description="Fetches car data from the custom API using a custom hook.",
    start_date=datetime(2026, 2, 3),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
) as dag:

    fetch_task = PythonOperator(
        task_id="fetch_cars",
        python_callable=_fetch_cars,
        op_kwargs={"conn_id": "carsapi"},
        templates_dict={
            "output_path": "/data/custom_hook/cars.json",
        },
    )

    clean_task = PythonOperator(
        task_id="clean_cars_data",
        python_callable=_clean_cars,
    )

    fetch_task >> clean_task