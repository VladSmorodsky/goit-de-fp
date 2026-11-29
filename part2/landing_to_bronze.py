import os
import sys
from pathlib import Path

import requests
from pyspark.sql import SparkSession

PROJECT_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = Path(os.getenv("DATA_DIR", PROJECT_DIR / "data"))
LANDING_DIR = DATA_DIR / "landing"
BRONZE_DIR = DATA_DIR / "bronze"

FTP_URL = "https://ftp.goit.study/neoversity/"
TABLES = ("athlete_bio", "athlete_event_results")


def download_data(table_name):
    downloading_url = FTP_URL + table_name + ".csv"
    file_path = LANDING_DIR / f"{table_name}.csv"
    print(f"Downloading from {downloading_url}")
    response = requests.get(downloading_url, timeout=120)

    if response.status_code == 200:
        LANDING_DIR.mkdir(parents=True, exist_ok=True)
        with open(file_path, "wb") as file:
            file.write(response.content)
        print(f"File downloaded successfully and saved as {file_path}")
        return file_path
    else:
        sys.exit(f"Failed to download the file. Status code: {response.status_code}")


if __name__ == "__main__":
    spark = SparkSession.builder.appName("LandingToBronze").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    for table in TABLES:
        csv_path = download_data(table)

        df = (
            spark.read
            .option("header", True)
            .option("escape", '"')
            .csv(str(csv_path))
        )

        bronze_path = BRONZE_DIR / table
        df.write.mode("overwrite").parquet(str(bronze_path))
        print(f"Table '{table}': {df.count()} rows saved to {bronze_path}")
        df.show()

    spark.stop()
