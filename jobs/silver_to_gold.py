import os

from pyspark.sql import SparkSession, DataFrame, functions as F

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

def build_genre_stats(df: DataFrame) -> DataFrame:
    return (
        df.withColumn('genre', F.explode(F.col('genres_array')))
        .groupBy('genre')
        .agg(
            F.count('*').alias('movie_count'),
            F.round(F.avg('average_rating'), 2).alias('avg_rating'),
            F.round(F.percentile_approx('average_rating', 0.5), 2).alias('median_rating'),
            F.sum('num_votes').alias('total_votes'),
            F.round(F.avg('runtime_minutes'), 1).alias('avg_runtime_minutes'),
            F.round(F.avg('rating_to_log_votes'), 3).alias('avg_rating_to_log_votes'),
        )
        .orderBy(F.col('movie_count').desc())
    )

def build_decade_stats(spark: SparkSession, df: DataFrame) -> DataFrame:
    df.createOrReplaceTempView('movies_silver')
    return spark.sql(""" 
        WITH decade_agg AS (SELECT decade,
                                   COUNT(*)                       AS movie_count,
                                   ROUND(AVG(average_rating), 2)  AS avg_rating,
                                   ROUND(AVG(runtime_minutes), 1) AS avg_runtime_minutes,
                                   SUM(num_votes)                 AS total_votes,
                                   ROUND(100.0 * SUM(CASE WHEN average_rating >= 7.0 THEN 1 ELSE 0 END) / COUNT(*),
                                         1)                       AS pct_high_rated
                            FROM movies_silver
                            GROUP BY decade)
        SELECT decade,
               movie_count,
               avg_rating,
               ROUND(avg_rating - LAG(avg_rating) OVER (ORDER BY decade), 2) AS rating_diff_vs_prev_decade,
               avg_runtime_minutes,
               total_votes,
               pct_high_rated
        FROM decade_agg
        ORDER BY decade
    """)

def main() -> None:
    jdbc_url, _ = get_postgres_config()
    with SparkSession.builder.appName('imdb-silver-to-gold').getOrCreate() as spark:
        spark.sparkContext.setLogLevel('WARN')
        print(f'JDBC: {jdbc_url}')

        silver = spark.read.parquet(SILVER_PATH)
        genre_stats = build_genre_stats(silver)
        genre_stats.show(30, truncate=False)
        decade_stats = build_decade_stats(spark, silver)
        decade_stats.show(30, truncate=False)


if __name__ == '__main__':
    main()