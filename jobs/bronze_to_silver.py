from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StringType, StructField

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


def main() -> None:
    with SparkSession.builder.appName("imdb-bronze-to-silver").getOrCreate() as spark:
        spark.sparkContext.setLogLevel("WARN")


if __name__ == '__main__':
    main()
