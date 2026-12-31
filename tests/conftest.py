"""Fixtures for wic-depot v2 integration tests against real Docker PostgreSQL and RustFS."""

import subprocess
import time
import uuid
from pathlib import Path

import boto3
import psycopg
import pytest
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

from depot.adapters import LocalSegmentStore, S3Config, S3SegmentStore
from depot.repositories.database import DatabasePool, apply_migrations

POSTGRES_IMAGE = "postgres:19-alpine"
RUSTFS_IMAGE = "rustfs/rustfs:latest"
LABEL = "wic-depot-test=1"


def _container_port(name: str, internal_port: int) -> int:
    out = subprocess.check_output(["docker", "port", name, f"{internal_port}/tcp"], text=True).strip()
    line = out.splitlines()[0]
    return int(line.rsplit(":", 1)[1])


def _remove_container(name: str) -> None:
    subprocess.run(["docker", "rm", "-f", "-v", name], check=False, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def _wait_postgres(dsn: str, timeout: float = 30.0) -> None:
    deadline = time.monotonic() + timeout
    last_err: Exception | None = None
    while time.monotonic() < deadline:
        try:
            with psycopg.connect(dsn, connect_timeout=2) as conn:
                conn.execute("SELECT 1")
                return
        except psycopg.OperationalError as err:
            last_err = err
            time.sleep(0.25)
    raise RuntimeError(f"PostgreSQL did not become ready within {timeout}s: {last_err}")


def _wait_s3(endpoint: str, access_key: str, secret_key: str, bucket: str, timeout: float = 30.0) -> None:
    client = boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        region_name="us-east-1",
        config=Config(s3={"addressing_style": "path"}, signature_version="s3v4"),
    )
    deadline = time.monotonic() + timeout
    last_err: Exception | None = None
    while time.monotonic() < deadline:
        try:
            client.list_buckets()
            try:
                client.create_bucket(Bucket=bucket)
            except ClientError as err:
                code = str((err.response or {}).get("Error", {}).get("Code", ""))
                if code not in ("BucketAlreadyOwnedByYou", "BucketAlreadyExists"):
                    raise
            return
        except (ClientError, BotoCoreError) as err:
            last_err = err
            time.sleep(0.25)
    raise RuntimeError(f"S3 server did not become ready within {timeout}s: {last_err}")


@pytest.fixture(scope="session")
def pg_admin_dsn() -> str:
    name = f"wic-depot-test-pg-{uuid.uuid4().hex[:8]}"
    subprocess.run(
        [
            "docker",
            "run",
            "-d",
            "--name",
            name,
            "--label",
            LABEL,
            "-e",
            "POSTGRES_USER=depot",
            "-e",
            "POSTGRES_PASSWORD=depot",
            "-e",
            "POSTGRES_DB=postgres",
            "-p",
            "127.0.0.1::5432",
            POSTGRES_IMAGE,
        ],
        check=True,
        stdout=subprocess.DEVNULL,
    )
    try:
        port = _container_port(name, 5432)
        dsn = f"postgresql://depot:depot@127.0.0.1:{port}/postgres"
        _wait_postgres(dsn)
        yield dsn
    finally:
        _remove_container(name)


@pytest.fixture()
def pg_dsn(pg_admin_dsn: str) -> str:
    """Create an isolated PostgreSQL database per test and drop it on teardown."""
    db_name = f"test_{uuid.uuid4().hex[:12]}"
    with psycopg.connect(pg_admin_dsn, autocommit=True) as conn:
        conn.execute(f'CREATE DATABASE "{db_name}"')
    base, _ = pg_admin_dsn.rsplit("/", 1)
    dsn = f"{base}/{db_name}"
    try:
        yield dsn
    finally:
        with psycopg.connect(pg_admin_dsn, autocommit=True) as conn:
            conn.execute(
                """
                SELECT pg_terminate_backend(pid)
                FROM pg_stat_activity
                WHERE datname = %s AND pid <> pg_backend_pid()
                """,
                (db_name,),
            )
            conn.execute(f'DROP DATABASE IF EXISTS "{db_name}"')


@pytest.fixture()
def pg_pool(pg_dsn: str) -> DatabasePool:
    pool = DatabasePool(pg_dsn, min_size=1, max_size=12)
    with pool.connection() as conn:
        apply_migrations(conn)
    try:
        yield pool
    finally:
        pool.close()


@pytest.fixture(scope="session")
def s3_endpoint() -> tuple[str, str, str, str]:
    name = f"wic-depot-test-s3-{uuid.uuid4().hex[:8]}"
    access_key = "depotaccess"
    secret_key = "depotsecret"
    bucket = "wic-depot-segments"
    subprocess.run(
        [
            "docker",
            "run",
            "-d",
            "--name",
            name,
            "--label",
            LABEL,
            "-e",
            f"RUSTFS_ACCESS_KEY={access_key}",
            "-e",
            f"RUSTFS_SECRET_KEY={secret_key}",
            "-e",
            "RUSTFS_VOLUMES=/data",
            "-e",
            "RUSTFS_ADDRESS=:9000",
            "-p",
            "127.0.0.1::9000",
            RUSTFS_IMAGE,
        ],
        check=True,
        stdout=subprocess.DEVNULL,
    )
    try:
        port = _container_port(name, 9000)
        endpoint = f"http://127.0.0.1:{port}"
        _wait_s3(endpoint, access_key, secret_key, bucket)
        yield endpoint, access_key, secret_key, bucket
    finally:
        logs = subprocess.run(["docker", "logs", name], capture_output=True, text=True)
        if logs.returncode != 0:
            print(logs.stdout, logs.stderr)
        _remove_container(name)


@pytest.fixture(params=["local", "s3"])
def segment_store(request: pytest.FixtureRequest, tmp_path: Path):
    if request.param == "local":
        yield LocalSegmentStore(tmp_path / "segments")
        return
    endpoint, access_key, secret_key, bucket = request.getfixturevalue("s3_endpoint")
    prefix = f"t-{uuid.uuid4().hex[:10]}"
    store = S3SegmentStore(
        S3Config(
            endpoint_url=endpoint,
            bucket=bucket,
            access_key=access_key,
            secret_key=secret_key,
            prefix=prefix,
        )
    )
    try:
        yield store
    finally:
        for key in store.list_keys():
            store.delete(key)
