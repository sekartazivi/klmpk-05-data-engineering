"""Utilitas data lake (RustFS/MinIO - S3 compatible): baca/tulis JSON & Parquet, bersihkan prefix."""
import io
import json
import os

import boto3
import polars as pl
from botocore.client import Config


def env(name, default=None):
    value = os.getenv(name, default)
    if value is None:
        raise RuntimeError(f"environment {name} wajib diisi")
    return value


def s3_client():
    return boto3.client(
        "s3",
        endpoint_url=env("S3_ENDPOINT"),
        aws_access_key_id=env("S3_ACCESS_KEY"),
        aws_secret_access_key=env("S3_SECRET_KEY"),
        region_name="us-east-1",
        config=Config(signature_version="s3v4"),
    )


def buckets():
    return {
        "bronze": env("S3_BUCKET_BRONZE", "bronze"),
        "silver": env("S3_BUCKET_SILVER", "silver"),
        "gold": env("S3_BUCKET_GOLD", "gold"),
        "state": env("S3_BUCKET_STATE", "state"),
    }


def list_keys(client, bucket, prefix=""):
    paginator = client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            yield obj["Key"]


def get_bytes(client, bucket, key):
    return client.get_object(Bucket=bucket, Key=key)["Body"].read()


def put_bytes(client, bucket, key, data, content_type="application/octet-stream"):
    client.put_object(Bucket=bucket, Key=key, Body=data, ContentType=content_type)


def read_json_docs(client, bucket, prefix=""):
    docs = []
    for key in list_keys(client, bucket, prefix):
        if key.endswith(".json"):
            docs.append(json.loads(get_bytes(client, bucket, key)))
    return docs


def read_parquet(client, bucket, prefix=""):
    frames = []
    for key in list_keys(client, bucket, prefix):
        if key.endswith(".parquet"):
            frames.append(pl.read_parquet(io.BytesIO(get_bytes(client, bucket, key))))
    if not frames:
        return None
    return pl.concat(frames, how="diagonal_relaxed")


def write_parquet(client, bucket, key, df):
    buf = io.BytesIO()
    df.write_parquet(buf)
    put_bytes(client, bucket, key, buf.getvalue(), "application/octet-stream")


def clear_prefix(client, bucket, prefix):
    keys = list(list_keys(client, bucket, prefix))
    for i in range(0, len(keys), 1000):
        batch = [{"Key": k} for k in keys[i : i + 1000]]
        if batch:
            client.delete_objects(Bucket=bucket, Delete={"Objects": batch})
    return len(keys)
