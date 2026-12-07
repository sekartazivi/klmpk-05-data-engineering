"""Buat bucket di object storage S3-compatible (RustFS) saat stack pertama kali menyala."""
import os
import time

import boto3
from botocore.client import Config
from botocore.exceptions import ClientError

ENDPOINT = os.environ["S3_ENDPOINT"]
BUCKETS = [b.strip() for b in os.getenv("S3_BUCKETS", "bronze,silver,gold,state").split(",") if b.strip()]


def client():
    return boto3.client(
        "s3",
        endpoint_url=ENDPOINT,
        aws_access_key_id=os.environ["S3_ACCESS_KEY"],
        aws_secret_access_key=os.environ["S3_SECRET_KEY"],
        region_name="us-east-1",
        config=Config(signature_version="s3v4"),
    )


for percobaan in range(1, 61):
    try:
        s3 = client()
        for bucket in BUCKETS:
            try:
                s3.create_bucket(Bucket=bucket)
                print(f"bucket dibuat: {bucket}")
            except ClientError as exc:
                kode = exc.response.get("Error", {}).get("Code", "")
                if kode in {"BucketAlreadyOwnedByYou", "BucketAlreadyExists"}:
                    print(f"bucket sudah ada: {bucket}")
                else:
                    raise
        print("semua bucket siap")
        break
    except Exception as exc:  # object storage belum siap
        print(f"menunggu object storage ({percobaan}/60): {exc}")
        time.sleep(2)
else:
    raise SystemExit("object storage tidak siap")
