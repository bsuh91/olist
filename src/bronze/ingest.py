"""
Bronze ingestion for landed CSV files.

What this module does:
  1. Finds every CSV that has landed in the landing volume.
  2. Skips files that are already in Bronze, so reruns don't duplicate
     data.
  3. Checks each file has exactly the expected columns, and refuses it
     if not.
  4. Loads each new file into Bronze exactly as received (all columns
     as strings), adding three metadata columns: snapshot_date,
     source_file, ingested_at.
  5. Checks that the Bronze row count matches the file's row count,
     so nothing is lost.

Expected landing layout:
  /Volumes/olist/raw/landing/customer/2026-01-01/olist_customers_dataset.csv
                                      ^^^^^^^^^^
                                      delivery date of the file
"""

import glob                # finds files that match a wildcard pattern
import re                  # regular expressions: pull the date out of a path
from datetime import date  # Python's date type

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F  # lit, col, current_timestamp...


# Regex that captures the date folder directly holding the file.
#   /(\d{4}-\d{2}-\d{2})/  -> a folder named YYYY-MM-DD (the captured part)
#   [^/]+$                 -> followed by the file name, at the end
# Example match: ".../customer/2026-01-01/file.csv" -> "2026-01-01"
# This is the date the file was DELIVERED.
# It's stored in Bronze for audit and tracing.
# (Customer SCD2 dates come from orders.order_purchase_timestamp,
# not from this.)
SNAPSHOT_PATTERN = re.compile(r"/(\d{4}-\d{2}-\d{2})/[^/]+$")


def parse_snapshot_date(path: str) -> date:
    """Return the snapshot date from a path, or raise ValueError."""
    match = SNAPSHOT_PATTERN.search(path)

    # No YYYY-MM-DD folder above the file (e.g. ".../customer/temp/x.csv").
    # Fail loudly: a file with no date can't be traced to a delivery.
    if not match:
        raise ValueError(f"No snapshot date folder in path: {path}")

    # fromisoformat turns "2026-01-01" into a date object.
    # It also raises ValueError for impossible dates like "2026-13-01",
    # which the regex alone would accept.
    return date.fromisoformat(match.group(1))


def check_columns(actual: list[str], expected: list[str], path: str) -> None:
    """Raise ValueError if the columns differ. Order doesn't matter."""
    # Sets compare names only, ignoring order: Spark matches columns by
    # NAME when appending to a table, so shuffled columns are still valid.
    missing = set(expected) - set(actual)  # expected, but not in the file
    extra = set(actual) - set(expected)    # in the file, but not expected

    # Either one means the supplier sent something different from the
    # agreed layout.
    # Missing: Delta would otherwise silently fill the column with NULLs.
    # Extra:   Delta would reject it anyway, but later, with a vaguer error.
    if missing or extra:
        # sorted() makes the message the same on every run (sets have no
        # fixed order), and names the exact columns, so the fix is obvious
        # from the error alone.
        raise ValueError(
            f"{path}: column mismatch. "
            f"missing: {sorted(missing)}, extra: {sorted(extra)}"
        )


def list_landed_files(landing_path: str) -> list[str]:
    """Return every CSV in the landing sub-folders, oldest date first."""
    # "*/*.csv" = any sub-folder, any CSV inside it.
    # We use * instead of a strict date pattern on purpose: a stray
    # non-date folder gets listed, then fails in parse_snapshot_date,
    # instead of being silently skipped.
    # sorted() processes files in date order, because folder names are
    # dates.
    return sorted(glob.glob(f"{landing_path}/*/*.csv"))


def already_ingested(spark: SparkSession, bronze_table: str) -> set[str]:
    """Return the set of file paths already loaded into Bronze."""
    # First run: the table may not exist yet, so nothing has been ingested.
    if not spark.catalog.tableExists(bronze_table):
        return set()

    # Every Bronze row records which file it came from (source_file).
    # The distinct list of those is "everything we've already loaded".
    rows = (
        spark.table(bronze_table)
        .select("source_file")
        .distinct()
        .collect()
    )

    # A set gives fast "is this file in here?" checks.
    return {r.source_file for r in rows}


def read_raw_csv(spark: SparkSession, path: str) -> DataFrame:
    """Read a CSV as delivered: header for names, every column a string."""
    # We deliberately do NOT set inferSchema=True.
    # Type inference can silently turn values it can't parse into NULL,
    # which is data loss.
    # Bronze keeps the raw values; converting types is Silver's job.
    return spark.read.option("header", True).csv(path)


def count_source_rows(path: str) -> int:
    """Count data rows in the file using plain Python, not Spark."""
    # Independent on purpose: if Spark misread the file, a Spark-based
    # count would make the same mistake and the check would pass anyway.
    # Volumes can be read like normal files, so open() works here.
    with open(path, encoding="utf-8") as f:
        # Count lines, then subtract 1 for the header row.
        # Caveat: only accurate if no field contains a line break
        # (true for customers and orders).
        return sum(1 for _ in f) - 1


def ingest_file(
    spark: SparkSession, path: str, bronze_table: str, columns: list[str]
) -> int:
    """Load one file into Bronze, then check nothing was lost.

    Returns the number of rows loaded.
    """
    raw = read_raw_csv(spark, path)

    # Refuse the file if its columns aren't exactly the expected ones.
    # raw.columns only reads the header row, so this is cheap.
    # It runs BEFORE the write, so a bad file never reaches Bronze.
    check_columns(raw.columns, columns, path)

    df = (
        raw
        # Delivery date from the folder name. Parsed BEFORE writing,
        # so a file with a bad path never reaches Bronze.
        .withColumn("snapshot_date", F.lit(parse_snapshot_date(path)))
        # Which file each row came from: duplicate-load protection
        # and auditing.
        .withColumn("source_file", F.lit(path))
        # When this load happened (system time). For auditing only.
        .withColumn("ingested_at", F.current_timestamp())
    )

    # Append-only: Bronze keeps every delivery; nothing is updated or
    # deleted.
    df.write.mode("append").saveAsTable(bronze_table)

    # Reconciliation: rows in the file vs rows now in Bronze for this file.
    expected = count_source_rows(path)
    loaded = (
        spark.table(bronze_table)
        .where(F.col("source_file") == path)
        .count()
    )

    # Known gap (parked): if this fails, the rows are already written,
    # and a rerun would skip the file. To be fixed by reconciling before
    # the write.
    if loaded != expected:
        raise RuntimeError(
            f"{path}: expected {expected} rows, Bronze has {loaded}"
        )

    return loaded


def ingest_new_files(
    spark: SparkSession,
    landing_path: str,
    bronze_table: str,
    columns: list[str],
) -> list[str]:
    """
    Entry point: load every landed file that isn't in Bronze yet.
    Safe to run any number of times. A second run with no new files
    does nothing.
    Returns the list of files ingested in this run.
    """
    # Files already loaded on previous runs.
    done = already_ingested(spark, bronze_table)

    # Everything landed, minus everything already loaded = new work.
    new_files = [p for p in list_landed_files(landing_path) if p not in done]

    # Load one file at a time, in date order.
    # If any file fails (bad columns, bad date, row mismatch), the run
    # stops there.
    for path in new_files:
        ingest_file(spark, path, bronze_table, columns)

    return new_files