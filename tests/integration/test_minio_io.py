import os

import pandas as pd
import pytest

from etl.settings import Settings
from etl.storage import MinioStore


@pytest.mark.integration
def test_minio_round_trip() -> None:
    endpoint = os.getenv("INTEG_MINIO_ENDPOINT")
    access_key = os.getenv("INTEG_MINIO_ACCESS_KEY")
    secret_key = os.getenv("INTEG_MINIO_SECRET_KEY")
    bucket = os.getenv("INTEG_MINIO_BUCKET", "bronze")

    if not endpoint or not access_key or not secret_key:
        pytest.skip("MinIO integration env vars not configured")

    settings = Settings(
        storage_backend="minio",
        local_data_dir=".data",
        minio_endpoint=endpoint,
        minio_access_key=access_key,
        minio_secret_key=secret_key,
        minio_region="us-east-1",
        minio_secure=False,
        bronze_bucket="bronze",
        silver_bucket="silver",
        gold_bucket="gold",
        audit_bucket="audit",
        postgres_dsn="",
    )

    store = MinioStore(settings)
    store.put_json(bucket, "integration/ping.json", {"ok": True})
    assert store.get_json(bucket, "integration/ping.json")["ok"] is True

    frame = pd.DataFrame([{"x": 2}, {"x": 3}])
    store.put_parquet_df(bucket, "integration/ping.parquet", frame)
    loaded = store.get_parquet_df(bucket, "integration/ping.parquet")
    assert int(loaded["x"].sum()) == 5
