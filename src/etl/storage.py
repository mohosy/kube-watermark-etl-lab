from __future__ import annotations

import io
import json
from pathlib import Path
from typing import Any, Protocol, cast

import boto3
import pandas as pd

from etl.settings import Settings


class Store(Protocol):
    def put_text(self, bucket: str, key: str, payload: str) -> None: ...

    def get_text(self, bucket: str, key: str) -> str: ...

    def put_json(self, bucket: str, key: str, payload: dict[str, Any]) -> None: ...

    def get_json(self, bucket: str, key: str) -> dict[str, Any]: ...

    def put_jsonl(self, bucket: str, key: str, records: list[dict[str, Any]]) -> None: ...

    def get_jsonl(self, bucket: str, key: str) -> list[dict[str, Any]]: ...

    def put_parquet_df(self, bucket: str, key: str, frame: pd.DataFrame) -> None: ...

    def get_parquet_df(self, bucket: str, key: str) -> pd.DataFrame: ...


class LocalStore:
    def __init__(self, base_dir: str) -> None:
        self.root = Path(base_dir)
        self.root.mkdir(parents=True, exist_ok=True)

    def _path(self, bucket: str, key: str) -> Path:
        destination = self.root / bucket / key
        destination.parent.mkdir(parents=True, exist_ok=True)
        return destination

    def put_text(self, bucket: str, key: str, payload: str) -> None:
        self._path(bucket, key).write_text(payload, encoding="utf-8")

    def get_text(self, bucket: str, key: str) -> str:
        return self._path(bucket, key).read_text(encoding="utf-8")

    def put_json(self, bucket: str, key: str, payload: dict[str, Any]) -> None:
        self.put_text(bucket, key, json.dumps(payload, indent=2, sort_keys=True))

    def get_json(self, bucket: str, key: str) -> dict[str, Any]:
        return cast(dict[str, Any], json.loads(self.get_text(bucket, key)))

    def put_jsonl(self, bucket: str, key: str, records: list[dict[str, Any]]) -> None:
        body = "\n".join(json.dumps(record, sort_keys=True) for record in records)
        self.put_text(bucket, key, body + "\n")

    def get_jsonl(self, bucket: str, key: str) -> list[dict[str, Any]]:
        raw = self.get_text(bucket, key).strip()
        if not raw:
            return []
        return [json.loads(line) for line in raw.splitlines()]

    def put_parquet_df(self, bucket: str, key: str, frame: pd.DataFrame) -> None:
        frame.to_parquet(self._path(bucket, key), index=False)

    def get_parquet_df(self, bucket: str, key: str) -> pd.DataFrame:
        return pd.read_parquet(self._path(bucket, key))


class MinioStore:
    def __init__(self, settings: Settings) -> None:
        self.client = boto3.client(
            "s3",
            endpoint_url=settings.minio_endpoint,
            aws_access_key_id=settings.minio_access_key,
            aws_secret_access_key=settings.minio_secret_key,
            region_name=settings.minio_region,
            use_ssl=settings.minio_secure,
        )

    def put_text(self, bucket: str, key: str, payload: str) -> None:
        self.client.put_object(Bucket=bucket, Key=key, Body=payload.encode("utf-8"))

    def get_text(self, bucket: str, key: str) -> str:
        response = self.client.get_object(Bucket=bucket, Key=key)
        body = response["Body"].read()
        return cast(bytes, body).decode("utf-8")

    def put_json(self, bucket: str, key: str, payload: dict[str, Any]) -> None:
        self.put_text(bucket, key, json.dumps(payload, indent=2, sort_keys=True))

    def get_json(self, bucket: str, key: str) -> dict[str, Any]:
        return cast(dict[str, Any], json.loads(self.get_text(bucket, key)))

    def put_jsonl(self, bucket: str, key: str, records: list[dict[str, Any]]) -> None:
        body = "\n".join(json.dumps(record, sort_keys=True) for record in records)
        self.put_text(bucket, key, body + "\n")

    def get_jsonl(self, bucket: str, key: str) -> list[dict[str, Any]]:
        raw = self.get_text(bucket, key).strip()
        if not raw:
            return []
        return [json.loads(line) for line in raw.splitlines()]

    def put_parquet_df(self, bucket: str, key: str, frame: pd.DataFrame) -> None:
        buffer = io.BytesIO()
        frame.to_parquet(buffer, index=False)
        self.client.put_object(Bucket=bucket, Key=key, Body=buffer.getvalue())

    def get_parquet_df(self, bucket: str, key: str) -> pd.DataFrame:
        response = self.client.get_object(Bucket=bucket, Key=key)
        return pd.read_parquet(io.BytesIO(response["Body"].read()))


def build_store(settings: Settings) -> Store:
    if settings.storage_backend == "minio":
        return MinioStore(settings)
    return LocalStore(settings.local_data_dir)
