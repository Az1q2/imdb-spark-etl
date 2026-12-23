import os

from pyspark.sql.window import Window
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

def build_top_movies_by_genre_decade(
        df: DataFrame,
        genre_stats: DataFrame,
        min_votes: int = 1000,
        top_n: int = 5,
) -> DataFrame:
    window_spec = Window.partitionBy('decade', 'genre').orderBy(
        F.col('average_rating').desc(),
        F.col('num_votes').desc(),
    )
    rating_window = Window.partitionBy('decade', 'genre').orderBy(
        F.col('average_rating').desc(),
    )
    genre_avg = genre_stats.select(
        'genre',
        F.col('avg_rating').alias('genre_avg_rating'),
    )

    return (
        df.filter(F.col('num_votes') >= min_votes)
        .withColumn('genre', F.explode(F.col('genres_array')))
        .withColumn('rank_in_genre_decade', F.row_number().over(window_spec))
        .withColumn('dense_rank_in_genre_decade', F.dense_rank().over(rating_window))
        .filter(F.col('rank_in_genre_decade') <= top_n)
        # genre_stats содержит всего ~27 строк — Broadcast Join избегает Shuffle большой таблицы
        .join(F.broadcast(genre_avg), on='genre', how='left')
        .withColumn(
            'rating_vs_genre_avg',
            F.round(F.col('average_rating') - F.col('genre_avg_rating'), 2),
        )
        .select(
            'decade',
            'genre',
            'rank_in_genre_decade',
            'dense_rank_in_genre_decade',
            'tconst',
            'title',
            'start_year',
            'runtime_minutes',
            'average_rating',
            'genre_avg_rating',
            'rating_vs_genre_avg',
            'num_votes',
            'rating_to_log_votes',
        )
        .orderBy('decade', 'genre', 'rank_in_genre_decade')
    )

def write_to_postgres(df: DataFrame, table_name: str, jdbc_url: str, properties: dict[str, str]) -> None:
    (
        df.write.option('truncate', 'true')
        .option('batchsize', '10000')
        .jdbc(url=jdbc_url, table=table_name, mode='overwrite', properties=properties)
     )
    print(f'Записана таблица: {table_name}')

def main() -> None:
    jdbc_url, properties = get_postgres_config()
    with SparkSession.builder.appName('imdb-silver-to-gold').getOrCreate() as spark:
        spark.sparkContext.setLogLevel('WARN')
        print(f'JDBC: {jdbc_url}')

        silver = spark.read.parquet(SILVER_PATH)
        silver.cache()

        genre_stats = build_genre_stats(silver)
        top_movies = build_top_movies_by_genre_decade(silver, genre_stats)
        print('--- Physical plan: mart_top_movies_by_genre_decade ---')
        top_movies.explain(mode='formatted')

        marts = {
            'mart_genre_stats': genre_stats,
            'mart_decade_stats': build_decade_stats(spark, silver),
            'mart_top_movies_by_genre_decade': top_movies,
        }

        for table_name, mart_df in marts.items():
            write_to_postgres(mart_df, table_name, jdbc_url, properties)

        silver.unpersist()

if __name__ == '__main__':
    main()