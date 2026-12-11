"""Helpers shared by the course lab notebooks.

- data_dir(): where lab data lives (a shared drive, the labs/data folder, or Colab)
- download(): polite downloads that skip files you already have and retry on failure
- one function per dataset used in the labs (taxi(), pageviews(), chirps_africa_monthly(), ...)
- spark(): start a local Spark session with laptop-friendly settings

Point every notebook at a shared copy of the data by setting an environment variable:
    export BDA_DATA=/path/to/shared/bda-data      (Linux, macOS, WSL)
    set BDA_DATA=D:\\bda-data                       (Windows)
"""
import gzip
import json
import os
import pathlib
import shutil
import sys
import time
import urllib.request

USER_AGENT = "AIMS-BDA-course/1.0 (lab notebooks)"
TLC = "https://d37ci6vzurychx.cloudfront.net"
CHIRPS = "https://data.chc.ucsb.edu/products/CHIRPS-2.0/africa_monthly/tifs"


def in_colab():
    return "google.colab" in sys.modules


def data_dir():
    """The folder that holds all lab data. Created if it does not exist."""
    if os.environ.get("BDA_DATA"):
        path = pathlib.Path(os.environ["BDA_DATA"])
    elif in_colab():
        path = pathlib.Path("/content/data")
    else:
        path = pathlib.Path(__file__).resolve().parent / "data"
    path.mkdir(parents=True, exist_ok=True)
    return path


def download(url, dest, retries=4):
    """Download url to dest, unless dest already exists. Retries with a growing pause."""
    dest = pathlib.Path(dest)
    if dest.exists() and dest.stat().st_size > 0:
        return dest
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_name(dest.name + ".part")
    for attempt in range(retries):
        try:
            request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
            with urllib.request.urlopen(request, timeout=120) as response, open(tmp, "wb") as f:
                shutil.copyfileobj(response, f, 1 << 20)
            tmp.replace(dest)
            print(f"downloaded {dest.name} ({dest.stat().st_size / 1e6:.1f} MB)")
            return dest
        except Exception as error:  # network problems, server errors, ...
            wait = 2 ** attempt
            print(f"  attempt {attempt + 1} failed for {url}: {error}. Waiting {wait} s")
            time.sleep(wait)
    raise RuntimeError(
        f"Could not download {url}.\n"
        f"Check your internet connection, or copy the file into {dest.parent} "
        f"from the shared course drive and run the cell again."
    )


# ---------------------------------------------------------------- datasets

def taxi(months=("2024-01",)):
    """New York yellow taxi trips, one Parquet file per month. Returns the list of paths."""
    return [download(f"{TLC}/trip-data/yellow_tripdata_{m}.parquet",
                     data_dir() / f"yellow_tripdata_{m}.parquet") for m in months]


def taxi_zones():
    """Lookup table from taxi zone ID to borough and zone name."""
    return download(f"{TLC}/misc/taxi_zone_lookup.csv", data_dir() / "taxi_zone_lookup.csv")


def pageviews(date="2024-03-15", hours=6):
    """Wikipedia hourly page view files for the first `hours` hours of one day."""
    y, m, d = date.split("-")
    base = f"https://dumps.wikimedia.org/other/pageviews/{y}/{y}-{m}"
    return [download(f"{base}/pageviews-{y}{m}{d}-{h:02d}0000.gz",
                     data_dir() / "pageviews" / f"pageviews-{y}{m}{d}-{h:02d}0000.gz")
            for h in range(hours)]


def gutenberg(book_id=2600):
    """A plain-text book from Project Gutenberg (2600 is War and Peace, about 3 MB)."""
    return download(f"https://www.gutenberg.org/cache/epub/{book_id}/pg{book_id}.txt",
                    data_dir() / f"gutenberg_{book_id}.txt")


def rwanda_districts():
    """Rwanda's 30 district boundaries (geoBoundaries, ADM2) as a GeoJSON file."""
    dest = data_dir() / "rwa_adm2.geojson"
    if dest.exists() and dest.stat().st_size > 0:
        return dest
    meta = data_dir() / "rwa_adm2_meta.json"
    download("https://www.geoboundaries.org/api/current/gbOpen/RWA/ADM2/", meta)
    info = json.loads(meta.read_text())
    url = info.get("simplifiedGeometryGeoJSON") or info["gjDownloadURL"]
    return download(url, dest)


def chirps_africa_monthly(years=(2023, 2024)):
    """CHIRPS monthly rainfall for Africa as GeoTIFFs (one per month). Returns the list of paths.

    If a download fails, check the file names at
    https://data.chc.ucsb.edu/products/CHIRPS-2.0/africa_monthly/tifs/
    """
    paths = []
    for year in years:
        for month in range(1, 13):
            name = f"chirps-v2.0.{year}.{month:02d}.tif"
            tif = data_dir() / "chirps" / name
            if not (tif.exists() and tif.stat().st_size > 0):
                gz = download(f"{CHIRPS}/{name}.gz", data_dir() / "chirps" / f"{name}.gz")
                with gzip.open(gz, "rb") as src, open(tif, "wb") as out:
                    shutil.copyfileobj(src, out)
                gz.unlink()
            paths.append(tif)
    return paths


def wikipedia_dump(lang="rw"):
    """The full articles dump of one (small) Wikipedia, compressed with bzip2."""
    name = f"{lang}wiki-latest-pages-articles.xml.bz2"
    return download(f"https://dumps.wikimedia.org/{lang}wiki/latest/{name}", data_dir() / name)


# ---------------------------------------------------------------- Spark

def spark(app="aims-bda-lab", memory="4g", shuffle_partitions=16):
    """Start (or reuse) a local Spark session with settings that suit a laptop."""
    from pyspark.sql import SparkSession
    session = (
        SparkSession.builder.appName(app)
        .master("local[*]")
        .config("spark.driver.memory", memory)
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("WARN")
    return session


def all_lab_data():
    """Download everything the in-class labs need. Run once, then share the folder."""
    taxi(("2024-01", "2024-02", "2024-03"))
    taxi_zones()
    pageviews(hours=6)
    gutenberg()
    rwanda_districts()
    chirps_africa_monthly()
    wikipedia_dump("rw")
    print("All lab data is in", data_dir())
