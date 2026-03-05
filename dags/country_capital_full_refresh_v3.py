from airflow import DAG
from airflow.models import Variable
from airflow.decorators import task
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook

from datetime import datetime
import requests


def get_snowflake_cursor():
    hook = SnowflakeHook(snowflake_conn_id="snowflake_conn")
    conn = hook.get_conn()
    return conn.cursor()


with DAG(
    dag_id="country_capital_full_refresh_v3",
    start_date=datetime(2026, 2, 23),
    schedule="@daily",
    catchup=False,
    tags=["ETL", "Snowflake"],
) as dag:

    country_url = Variable.get("country_capital_url")
    latitude = Variable.get("latitude")
    longitude = Variable.get("longitude")

    target_table = "SCHEMA_RAW.COUNTRY_CAPITAL"

    @task
    def extract(url):
        response = requests.get(url)
        response.raise_for_status()
        return response.text

    @task
    def transform(text, lat, lon):
        lines = text.strip().split("\n")
        records = []
        
        for line in lines[1:]:
            parts = line.split(",")

        # Take only first two columns
            country = parts[0].strip()
            capital = parts[1].strip()

            records.append((country, capital, lat, lon))

        return records
        return records

    @task
    def load(records, table_name):
        cursor = get_snowflake_cursor()

        try:
            cursor.execute("BEGIN;")

            cursor.execute(f"""
                CREATE TABLE IF NOT EXISTS {table_name} (
                    country VARCHAR PRIMARY KEY,
                    capital VARCHAR,
                    latitude VARCHAR,
                    longitude VARCHAR
                );
            """)

            cursor.execute(f"DELETE FROM {table_name};")

            insert_sql = f"""
                INSERT INTO {table_name} (country, capital, latitude, longitude)
                VALUES (%s, %s, %s, %s)
            """

            for record in records:
                cursor.execute(insert_sql, record)

            cursor.execute("COMMIT;")

        except Exception as e:
            cursor.execute("ROLLBACK;")
            raise e

    data = extract(country_url)
    transformed = transform(data, latitude, longitude)
    load(transformed, target_table)