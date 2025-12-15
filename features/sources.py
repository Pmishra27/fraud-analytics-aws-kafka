from feast import FileSource
from feast.data_format import ParquetFormat

training_labeled = FileSource(
    name="training_labeled",
    path="s3://fraud-analytics-bank-rangammishra-20250827070044/training/transactions_labeled_ts_entities.parquet",
    timestamp_field="event_ts",      # <-- new column we just created
    created_timestamp_column=None,
    file_format=ParquetFormat(),
)

# Optional JSON source can stay as-is or commented out
raw_payments_json = FileSource(
    name="raw_payments_json",
    path="s3://fraud-analytics-bank-rangammishra-20250827070044/raw_payments/dt=*/hour=*/*.json.gz",
    timestamp_field="txn_ts",        # update later if needed
    created_timestamp_column=None,
)
