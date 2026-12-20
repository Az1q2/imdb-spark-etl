from pyspark.sql import SparkSession, DataFrame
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
        basic.show(5, truncate=False)
        ratings.show(5, truncate=False)

if __name__ == '__main__':
    main()
