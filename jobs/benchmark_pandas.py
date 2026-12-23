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

if __name__ == '__main__':
    main()