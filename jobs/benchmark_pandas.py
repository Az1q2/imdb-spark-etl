import resource
import csv
import os
import time
import shutil
from pathlib import Path

import numpy as np
import pandas as pd

DATA_DIR = Path(os.environ["IMDB_DATA_DIR"])
OUTPUT_DIR = Path("/tmp/imdb_pandas_silver")


def get_peak_ram_mb() -> float:
    # На Linux ru_maxrss возвращается в килобайтах
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024

def read_imdb_tsv(path: Path, dtype: dict[str, str] | type[str]) -> pd.DataFrame:
    return pd.read_csv(
        path,
        sep='\t',
        na_values=[r'\N'],
        keep_default_na=False,
        quoting=csv.QUOTE_NONE,
        dtype=dtype,
    )

def clean_and_join(basics:pd.DataFrame, ratings:pd.DataFrame) -> pd.DataFrame:
    movies = basics.loc[
        basics['titleType'] == 'movie',
        ["tconst", "primaryTitle", "startYear", "runtimeMinutes", "genres"],
    ].copy()

    movies = movies.rename(
        columns = {
            "primaryTitle": "title",
            "startYear": "start_year",
            "runtimeMinutes": "runtime_minutes",
        }
    )
    movies["start_year"] = pd.to_numeric(movies["start_year"], errors="coerce")
    movies["runtime_minutes"] = pd.to_numeric(movies["runtime_minutes"], errors="coerce")

    movies = movies.loc[
        movies["start_year"].between(1890, 2026)
        & movies["runtime_minutes"].between(20, 400)
        & movies["genres"].notna()
        ].copy()

    movies['start_year'] = movies['start_year'].astype('int32')
    movies["runtime_minutes"] = movies["runtime_minutes"].astype("int32")

    ratings_clean = ratings.rename(
        columns={
            "averageRating": "average_rating",
            "numVotes": "num_votes",
        }
    )

    return movies.merge(ratings_clean, on='tconst', how='inner')

def add_features(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    log_votes = np.log10(df['num_votes'].astype('float64'))
    genres_array = df['genres'].str.split(',')

    df['log_votes'] = log_votes
    df["rating_to_log_votes"] = df["average_rating"] / (log_votes + 1)
    df['genres_array'] = genres_array
    df["primary_genre"] = genres_array.str[0]
    df["movies_age"] = 2026 - df["start_year"]
    df["decade"] = (df["start_year"] // 10) * 10
    return df

def validate_silver(df: pd.DataFrame) -> int:
    total = len(df)
    if total == 0:
        raise ValueError("Dataset пуст")
    null_tconst = int(df["tconst"].isna().sum())
    if null_tconst > 0:
        raise ValueError(f"{null_tconst} пустых id")
    unique_tconst = df["tconst"].nunique()
    if unique_tconst != total:
        raise ValueError(f"Найдены дубликаты {unique_tconst} != {total}")
    bad_ratings = int(
        (
                ~df["average_rating"].between(1.0, 10.0)
                | df["num_votes"].isna()
                | (df["num_votes"] <= 0)
        ).sum()
    )
    if bad_ratings > 0:
        raise ValueError(f"Количество невалидных рейтингов: {bad_ratings}")
    return total


def main() -> None:
    t0 = time.perf_counter()
    basics = read_imdb_tsv(DATA_DIR / "title.basics.tsv.gz", dtype=str)
    ratings = read_imdb_tsv(
        DATA_DIR / "title.ratings.tsv.gz",
        dtype= {"tconst": "string", "averageRating": "float64", "numVotes": "Int32"},
    )
    t_read = time.perf_counter() - t0
    print(
        f"Чтение: {t_read:.2f}s | basics={len(basics):,}, ratings={len(ratings):,} "
        f"| peak RAM={get_peak_ram_mb():.1f} MB"
    )

    t1 = time.perf_counter()
    movies = clean_and_join(basics, ratings)
    del basics, ratings
    t_clean = time.perf_counter() - t1
    print(
        f"Очистка + join: {t_clean:.2f}s | movies={len(movies):,} "
        f"| peak RAM={get_peak_ram_mb():,.1f} MB"
    )

    t2 = time.perf_counter()
    movies = add_features(movies)
    t_feat = time.perf_counter() - t2

    t3 = time.perf_counter()
    total_rows = validate_silver(movies)
    t_val = time.perf_counter() - t3

    t4 = time.perf_counter()
    if OUTPUT_DIR.exists():
        shutil.rmtree(OUTPUT_DIR)
    movies.to_parquet(
        OUTPUT_DIR,
        index=False,
        partition_cols=["decade"],
        engine="pyarrow",
    )
    t_write = time.perf_counter() - t4

    t_total = time.perf_counter() - t0
    print(f"Признаки: {t_feat:.2f}s | Валидация: {t_val:.2f}s (строк={total_rows:,})")
    print(f"Запись Parquet: {t_write:.2f}s -> {OUTPUT_DIR}")
    print(f"ИТОГО Pandas: {t_total:.2f}s | peak RAM={get_peak_ram_mb():,.1f} MB")


if __name__ == '__main__':
    main()