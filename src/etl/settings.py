from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml


@dataclass(frozen=True)
class Settings:
    storage_backend: str
    local_data_dir: str
    minio_endpoint: str
    minio_access_key: str
    minio_secret_key: str
    minio_region: str
    minio_secure: bool
    bronze_bucket: str
    silver_bucket: str
    gold_bucket: str
    audit_bucket: str
    postgres_dsn: str


DEFAULT_CONFIG_PATH = Path(__file__).resolve().parents[2] / "config" / "settings.yaml"


def _load_yaml(path: Path) -> dict[str, Any]:
    if not path.exists():
        return {}
    with path.open("r", encoding="utf-8") as handle:
        loaded = yaml.safe_load(handle) or {}
    if not isinstance(loaded, dict):
        raise ValueError("settings yaml must be a mapping")
    return loaded


def load_settings(config_path: Path = DEFAULT_CONFIG_PATH) -> Settings:
    payload = _load_yaml(config_path)

    def pick(name: str, default: Any) -> Any:
        env_name = name.upper()
        if env_name in os.environ:
            return os.environ[env_name]
        return payload.get(name, default)

    minio_secure = str(pick("minio_secure", "false")).lower() in {"1", "true", "yes"}
    return Settings(
        storage_backend=str(pick("storage_backend", "local")),
        local_data_dir=str(pick("local_data_dir", ".data")),
        minio_endpoint=str(pick("minio_endpoint", "http://localhost:9000")),
        minio_access_key=str(pick("minio_access_key", "minioadmin")),
        minio_secret_key=str(pick("minio_secret_key", "minioadmin")),
        minio_region=str(pick("minio_region", "us-east-1")),
        minio_secure=minio_secure,
        bronze_bucket=str(pick("bronze_bucket", "bronze")),
        silver_bucket=str(pick("silver_bucket", "silver")),
        gold_bucket=str(pick("gold_bucket", "gold")),
        audit_bucket=str(pick("audit_bucket", "audit")),
        postgres_dsn=str(pick("postgres_dsn", "")),
    )
