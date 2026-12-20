"""
Bronze ingestion for landed CSV files.

What this module does:
  1. Finds every CSV that has landed in the landing volume.
  2. Skips files that are already in Bronze, so reruns don't duplicate data.
  3. Loads each new file into Bronze exactly as received (all columns as strings),
     adding three metadata columns: snapshot_date, source_file, ingested_at.
  4. Checks that the Bronze row count matches the file's row count, so nothing is lost.

Expected landing layout:
  /Volumes/olist/raw/landing/customer/2026-01-01/olist_customers_dataset.csv
                                      ^^^^^^^^^^
                                      business (snapshot) date
"""

import glob                  # finds files that match a wildcard pattern
import re                    # regular expressions, used to pull the date out of a path
from datetime import date    # Python's date type

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F   # Spark column functions: lit, col, current_timestamp...


# Regex that captures the date folder directly holding the file.
#   /(\d{4}-\d{2}-\d{2})/  -> a folder named YYYY-MM-DD (the captured part)
#   [^/]+$                 -> followed by the file name, at the end of the path
# Example match: ".../customer/2026-01-01/file.csv" -> "2026-01-01"
# This date describes WHAT DAY THE DATA IS FOR (the business date),
# not when we loaded it. SCD2 in Silver uses it for valid_from / valid_to.
SNAPSHOT_PATTERN = re.compile(r"/(\d{4}-\d{2}-\d{2})/[^/]+$")


def parse_snapshot_date(path: str) -> date:
    """Return the snapshot date from a file path, or raise ValueError if there isn't a valid one."""
    match = SNAPSHOT_PATTERN.search(path)

    # No YYYY-MM-DD folder above the file (e.g. ".../customer/temp/file.csv").
    # Fail loudly: a file with no date would corrupt SCD2 history.
    if not match:
        raise ValueError(f"No snapshot date folder in path: {path}")

    # fromisoformat turns "2026-01-01" into a date object.
    # It also raises ValueError for impossible dates like "2026-13-01",
    # which the regex alone would accept.
    return date.fromisoformat(match.group(1))


def list_landed_files(landing_path: str) -> list[str]:
    """Return every CSV in the landing folder's sub-folders, oldest date first."""
    # "*/*.csv" = any sub-folder, any CSV inside it.
    # We use * instead of a strict date pattern on purpose: a stray non-date folder
    # gets listed, then fails in parse_snapshot_date, instead of being silently skipped.
    # sorted() means files are processed in date order, because the folder names are dates.
    return sorted(glob.glob(f"{landing_path}/*/*.csv"))


def already_ingested(spark: SparkSession, bronze_table: str) -> set[str]:
    """Return the set of file paths already loaded into Bronze."""
    # First run: the table may not exist yet, so nothing has been ingested.
    if not spark.catalog.tableExists(bronze_table):
        return set()

    # Every Bronze row records which file it came from (source_file).
    # The distinct list of those is "everything we've already loaded".
    rows = spark.table(bronze_table).select("source_file").distinct().collect()

    # A set gives fast "is this file in here?" checks.
    return {r.source_file for r in rows}


def read_raw_csv(spark: SparkSession, path: str) -> DataFrame:
    """Read a CSV exactly as delivered: header row used for column names, every column as a string."""
    # We deliberately do NOT set inferSchema=True.
    # Type inference can silently turn values it can't parse into NULL, which is data loss.
    # Bronze keeps the raw values; converting types is Silver's job.
    return spark.read.option("header", True).csv(path)


def count_source_rows(path: str) -> int:
    """Count data rows in the file using plain Python, independently of Spark."""
    # Independent on purpose: if Spark misread the file, a Spark-based count
    # would make the same mistake and the check would pass anyway.
    # Volumes can be read like normal files, so open() works here.
    with open(path, encoding="utf-8") as f:
        # Count lines, then subtract 1 for the header row.
        # Caveat: only accurate if no field contains a line break (true for Olist customers).
        return sum(1 for _ in f) - 1


def ingest_file(spark: SparkSession, path: str, bronze_table: str) -> int:
    """Load one file into Bronze, then check nothing was lost. Returns the number of rows loaded."""
    df = (
        read_raw_csv(spark, path)
        # Business date from the folder name. Parsed BEFORE writing,
        # so a file with a bad path never reaches Bronze.
        .withColumn("snapshot_date", F.lit(parse_snapshot_date(path)))
        # Which file each row came from: used for duplicate-load protection and auditing.
        .withColumn("source_file", F.lit(path))
        # When this load happened (system time). For auditing only, never used for SCD2 dates.
        .withColumn("ingested_at", F.current_timestamp())
    )

    # Append-only: Bronze keeps every delivery, nothing is updated or deleted.
    # Delta enforces the table's schema, so unexpected columns make this fail loudly.
    df.write.mode("append").saveAsTable(bronze_table)

    # Reconciliation: rows in the file vs rows now in Bronze for this file.
    expected = count_source_rows(path)
    loaded = spark.table(bronze_table).where(F.col("source_file") == path).count()

    # Known gap: if this fails, the rows are already written. That's acceptable for now,
    # because the job stops and you investigate. An audit table would handle it properly later.
    if loaded != expected:
        raise RuntimeError(f"{path}: expected {expected} rows, Bronze has {loaded}")

    return loaded


def ingest_new_files(spark: SparkSession, landing_path: str, bronze_table: str) -> list[str]:
    """
    Entry point: load every landed file that isn't in Bronze yet.
    Safe to run any number of times. A second run with no new files does nothing.
    Returns the list of files ingested in this run.
    """
    # Files already loaded on previous runs.
    done = already_ingested(spark, bronze_table)

    # Everything landed, minus everything already loaded = new work.
    new_files = [p for p in list_landed_files(landing_path) if p not in done]

    # Load one file at a time, in date order.
    # If any file fails, the run stops there and later files aren't loaded.
    for path in new_files:
        ingest_file(spark, path, bronze_table)

    return new_files