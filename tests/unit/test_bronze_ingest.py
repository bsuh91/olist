"""
tests/unit/test_bronze_ingest.py

Tests for Bronze ingestion (src/bronze/ingest.py).

Why: these check the logic on small, controlled inputs BEFORE it touches real data.
If these pass, a later failure on real data points to the data, not the code.

pytest runs every function whose name starts with test_.
Each name describes the rule it checks, so a failure reads like a broken rule.
"""

# os: create folders for the fake landed file.
import os

# shutil: delete a folder and everything in it (clean-up between runs).
import shutil

# date: build the expected date to compare against.
from datetime import date

# pytest: provides pytest.raises, which checks that code fails the way it should.
import pytest

# The two functions under test, imported from your src/ code.
from src.bronze.ingest import ingest_new_files, parse_snapshot_date


# Same header row as the real Olist customers CSV,
# so the fake file matches the Bronze table's columns exactly.
HEADER = "customer_id,customer_unique_id,customer_zip_code_prefix,customer_city,customer_state\n"


# =============================================================================
# Snapshot date rules
# =============================================================================
# These need no Spark: plain Python, so they run in milliseconds.
# Why test this so thoroughly: every SCD2 date in Silver comes from this function.
# A wrong date here would quietly corrupt all customer history.


def test_parse_snapshot_date_reads_folder():
    # Normal case: the folder directly holding the file is a valid date.
    # Expect that date back as a Python date object.
    assert parse_snapshot_date("/x/customer/2026-01-02/file.csv") == date(2026, 1, 2)


def test_parse_snapshot_date_rejects_missing_date():
    # File dropped straight into customer/ with no date folder.
    # pytest.raises(ValueError): the test PASSES only if this line raises ValueError.
    # The code must refuse, not guess a date.
    with pytest.raises(ValueError):
        parse_snapshot_date("/x/customer/file.csv")


def test_parse_snapshot_date_rejects_impossible_date():
    # "2026-13-01" has the right shape (matches the regex) but month 13 doesn't exist.
    # Checks we validate the date itself, not just its format.
    with pytest.raises(ValueError):
        parse_snapshot_date("/x/customer/2026-13-01/file.csv")


def test_parse_snapshot_date_rejects_non_date_folder():
    # A stray folder like "temp" must fail loudly.
    # It must never be loaded with a wrong date or skipped without telling you.
    with pytest.raises(ValueError):
        parse_snapshot_date("/x/customer/temp/file.csv")


# =============================================================================
# Rerun safety (idempotency)
# =============================================================================
# Running ingestion twice must give the same result as running it once.
# This test needs Spark and Delta, so it asks for the spark and test_schema
# fixtures from conftest.py by naming them as parameters.


def test_ingesting_twice_does_not_duplicate(spark, test_schema):
    # --- Arrange: set up known inputs ---

    # Test-only locations: the test volume and test schema.
    # Never real landing or Bronze, so this can't create fake deliveries.
    landing = "/Volumes/olist/test/files/landing_idempotency"
    table = f"{test_schema}.bronze_customers_idempotency"

    # Clean slate: remove leftovers from previous runs.
    # Without this, the second time you run the tests the table would already hold rows,
    # and the test would fail for the wrong reason.
    # ignore_errors=True: don't fail if the folder doesn't exist yet (first run).
    shutil.rmtree(landing, ignore_errors=True)
    spark.sql(f"DROP TABLE IF EXISTS {table}")

    # Create one tiny landed file using the same layout as real landing:
    # <landing>/<YYYY-MM-DD>/<file>.csv
    folder = f"{landing}/2026-01-01"
    os.makedirs(folder)

    # Write the header plus exactly 2 known rows.
    # Note "01001": the leading zero must survive, which is why Bronze stores strings.
    with open(f"{folder}/customers.csv", "w") as f:
        f.write(HEADER)
        f.write("c1,u1,01001,sao paulo,SP\n")
        f.write("c2,u2,20000,rio de janeiro,RJ\n")

    # --- Act: run the code under test ---

    # Run ingestion twice, as if a job were accidentally re-run.
    first = ingest_new_files(spark, landing, table)
    second = ingest_new_files(spark, landing, table)

    # --- Assert: check the outcome ---

    # First run found and loaded the one new file.
    assert len(first) == 1

    # Second run found nothing new: the file is already in Bronze.
    assert second == []

    # Table still holds 2 rows, not 4. The rerun didn't duplicate anything.
    assert spark.table(table).count() == 2