from pyspark.sql import SparkSession, DataFrame, functions as F
from pyspark.sql.types import StructType, StringType, StructField, DoubleType, IntegerType

BASICS_SCHEMA = StructType([
    StructField("tconst", StringType(), True),
    StructField("titleType", StringType(), True),
    StructField("primaryTitle", StringType(), True),
    StructField("originalTitle", StringType(), True),
    StructField("isAdult", StringType(), True),
    StructField("startYear", StringType(), True),
    StructField("endYear", StringType(), True),
    StructField("runtimeMinutes", StringType(), True),
    StructField("genres", StringType(), True),
])

RATINGS_SCHEMA = StructType([
    StructField("tconst", StringType(), True),
    StructField("averageRating", DoubleType(), True),
    StructField("numVotes", IntegerType(), True),
])

def read_imdb_tsv(spark: SparkSession, path: str, schema: StructType) -> DataFrame:
    return (
        spark.read.option('sep', '\t')
        .option('header', 'true')
        .option('nullValue', r'\N')
        .option('quote', '\u0000')
        .schema(schema)
        .csv(path)
    )

def clean_and_join(basics: DataFrame, ratings: DataFrame) -> DataFrame:
    # последовательное изменение таблиц (не как в постгрес)
    movies = (
        basics.filter(F.col('titleType') == 'movie')
        .select(
            F.col('tconst'),
            F.col('primaryTitle').alias('title'),
            F.expr('TRY_CAST(startYear AS INT)').alias('start_year'),
            F.expr('TRY_CAST(runtimeMinutes AS INT)').alias('runtime_minutes'),
            F.col('genres'),
        )
        .filter(
            F.col('start_year').between(1890,2026)
            & F.col('runtime_minutes').between(20, 400)
            & F.col('genres').isNotNull()
        )
    )

    ratings_clean = ratings.select(
        F.col('tconst'),
        F.col('averageRating').alias('average_rating'),
        F.col('numVotes').alias('num_votes')
    )

    return movies.join(ratings_clean, on='tconst', how='inner')

def add_features(df: DataFrame) -> DataFrame:
    # обычный шаблон, не считает сразу
    log_votes = F.log10(F.col('num_votes'))
    genres_array = F.split(F.col('genres'), ',')

    return (
        df.withColumn('log_votes', log_votes)
        # счётчик накрутки
        .withColumn('rating_to_log_votes', F.col('average_rating') / (log_votes + 1))
        .withColumn('genres_array', genres_array)
        .withColumn('primary_genre', genres_array.getItem(0))
        .withColumn('movies_age', 2026 - F.col('start_year'))
        # cast, потому что возвращает bigint/long
        .withColumn('decade', (F.floor(F.col('start_year') / 10) * 10).cast('int'))
    )

def main() -> None:
    with SparkSession.builder.appName("imdb-bronze-to-silver").getOrCreate() as spark:
        spark.sparkContext.setLogLevel("WARN")

        # нужен именно путь в hdfs или s3
        basic = read_imdb_tsv(
            spark,
            "hdfs://namenode:8020/imdb/bronze/title.basics.tsv.gz",
            BASICS_SCHEMA
        )
        ratings = read_imdb_tsv(
            spark,
            "hdfs://namenode:8020/imdb/bronze/title.ratings.tsv.gz",
            RATINGS_SCHEMA
        )
        movies = clean_and_join(basic, ratings)
        movies = add_features(movies)
        movies.printSchema()
        # truncate=False убирает '...', если строчка длинная
        movies.show(5, truncate=False)

if __name__ == '__main__':
    main()
