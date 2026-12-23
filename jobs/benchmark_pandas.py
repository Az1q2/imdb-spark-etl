import resource
import csv
import os
import time
from pathlib import Path

import pandas as pd

DATA_DIR = Path(os.environ["IMDB_DATA_DIR"])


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


if __name__ == '__main__':
    main()