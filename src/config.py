 """
  src/config.py

  The "WHERE" and "WHAT" of the pipeline: one entry per dataset.
    * Where its files land, and which Bronze table they go to.
    * Which columns its files must have.

  This file only holds values. It runs nothing.
  The logic in src/bronze/ingest.py never mentions a dataset by name:
  the notebook reads an entry from here and passes it in.

  To add a dataset: create its landing folder and Bronze table,
  then add an entry here with the same keys.
  """
  CUSTOMERS = {
      # Where the supplier drops customer files, one date folder per delivery:
      #   .../landing/customer/2026-01-01/olist_customers_dataset.csv
      "landing_path": "/Volumes/olist/raw/landing/customer",

      # Bronze table the rows are appended to (created in setup/01_create_bronze_customers.sql).
      "bronze_table": "olist.bronze.customers",

      # Columns every customers file MUST have, exactly as in its header row.
      # Ingestion checks the file's header against this list BEFORE writing:
      #   - a missing column fails the load (the source file is wrong)
      #   - an extra column fails the load (the supplier changed the file)
      # Without this, Delta would quietly fill a missing column with NULLs.
      # Only the source columns go here: snapshot_date, source_file and
      # ingested_at are added by our code, so they're never in the file.
      "columns": [
          "customer_id",
          "customer_unique_id",
          "customer_zip_code_prefix",
          "customer_city",
          "customer_state",
      ],
  }
    ORDERS = {
      # Same layout as customers: .../landing/orders/2026-01-01/olist_orders_dataset.csv
      "landing_path": "/Volumes/olist/raw/landing/orders",

      # Created in setup/04_create_bronze_orders.sql.
      "bronze_table": "olist.bronze.orders",

      # Same rule as customers: the file's header must match this list exactly.
      "columns": [
          "order_id",
          "customer_id",                     # join key to customers
          "order_status",
          "order_purchase_timestamp",        # SCD2 effective date for customers (used in Silver)
          "order_approved_at",
          "order_delivered_carrier_date",
          "order_delivered_customer_date",
          "order_estimated_delivery_date",
      ],
  }
