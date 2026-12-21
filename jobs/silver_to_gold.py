import os

from pyspark.sql import SparkSession

SILVER_PATH = "hdfs://namenode:8020/imdb/silver/movies"

def get_postgres_config() -> tuple[str, dict[str, str]]:
    # вместо getenv
    host = os.environ['POSTGRES_HOST']
    port = os.environ['POSTGRES_PORT']
    db = os.environ['POSTGRES_DB']
    user = os.environ['POSTGRES_USER']
    password = os.environ['POSTGRES_PASSWORD']
    # для джава драйвера
    jdbc_url = f'jdbc:postgresql://{host}:{port}/{db}'

    # параметры подключения, кроме адреса
    properties = {
        'user': user,
        'password': password,
        'driver': 'org.postgresql.Driver',
    }
    return jdbc_url, properties

def main() -> None:
    jdbc_url, _ = get_postgres_config()
    with SparkSession.builder.appName('imdb-silver-to-gold').getOrCreate() as spark:
        spark.sparkContext.setLogLevel('WARN')
        print(f'JDBC: {jdbc_url}')

        silver = spark.read.parquet(SILVER_PATH)
        silver.printSchema()
        silver.show(5, truncate=False)

if __name__ == '__main__':
    main()