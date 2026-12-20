"""
tests/conftest.py

Shared pytest setup.

pytest automatically loads any file named conftest.py before running
tests. Anything marked @pytest.fixture here can be used by any test,
just by naming it as a parameter, e.g. def test_x(spark, test_schema):
"""

# sys: gives access to sys.path, the list of folders Python searches
# when you import something.
import sys

# Path: works with file paths as objects,
# e.g. "the folder two levels above this file".
from pathlib import Path

# pytest: the test framework. We use it for @pytest.fixture (shared setup).
import pytest

# SparkSession: the entry point to Spark.
# Every DataFrame and SQL call goes through it.
from pyspark.sql import SparkSession


# ----------------------------------------------------------------------
# Make "from src..." imports work
# ----------------------------------------------------------------------
# Work out the repo root from THIS file's location, not from the
# current folder.
# Why: different runners (run_tests, the editor's "Run tests" button,
# CI later) start pytest from different folders. conftest.py is always
# at <repo>/tests/conftest.py, so one level above its folder is always
# the repo root, whoever runs the tests.
#   __file__      -> /Workspace/.../olist/tests/conftest.py
#   .parents[0]   -> /Workspace/.../olist/tests
#   .parents[1]   -> /Workspace/.../olist          (repo root)
REPO_ROOT = Path(__file__).resolve().parents[1]

# Python only finds src if its parent folder (the repo root) is in
# sys.path. insert(0, ...) puts it FIRST in the search order, so our
# code wins if any installed library has a module with the same name.
sys.path.insert(0, str(REPO_ROOT))


# ----------------------------------------------------------------------
# Where test tables live
# ----------------------------------------------------------------------
# Defined once here so no test types a schema name by hand.
# This keeps tests away from the real bronze and silver schemas:
# a test can't accidentally overwrite or drop real pipeline tables.
TEST_SCHEMA = "olist.test"


# ----------------------------------------------------------------------
# Fixture: spark
# ----------------------------------------------------------------------
# @pytest.fixture: marks this function as shared setup.
#   Any test with a parameter called "spark" receives what this returns.
# scope="session": runs ONCE for the whole test run, not once per test.
#   Saves time and Free Edition serverless quota.
@pytest.fixture(scope="session")
def spark():
    # In a Databricks notebook, Spark is already running.
    # getOrCreate() returns that existing session instead of starting
    # a new one. (Run locally, it would start a new session instead.)
    return SparkSession.builder.getOrCreate()


# ----------------------------------------------------------------------
# Fixture: test_schema
# ----------------------------------------------------------------------
# Takes "spark" as a parameter, so pytest runs the spark fixture first
# and passes the session in. Fixtures can depend on other fixtures.
# scope="session": the schema check runs once per test run.
@pytest.fixture(scope="session")
def test_schema(spark):
    # Make sure the test schema exists before any test writes to it.
    # IF NOT EXISTS: safe to run every time; does nothing if it's
    # already there.
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {TEST_SCHEMA}")

    # Give tests the schema name. They build table names from it, e.g.
    #   f"{test_schema}.bronze_customers_idempotency"
    #   -> "olist.test.bronze_customers_idempotency"
    return TEST_SCHEMA