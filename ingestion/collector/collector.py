"""
Collector: konsumen NATS dari aplikasi UTS Sistem Terdistribusi -> bronze (MinIO).

Ini jalur ingestion (b) "fire and forget events pushed by the application":
aplikasi menerbitkan event ke NATS tanpa menunggu konsumen; collector menyimpan
event mentah apa adanya ke data lake dengan metadata _ingested_at, _source, _batch_id.
"""
import asyncio
import json
import logging
import os
import uuid
from datetime import datetime, timezone

import boto3
import nats
from botocore.client import Config

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
log = logging.getLogger("collector")

SUBJECTS = [s.strip() for s in os.getenv("SUBSCRIBE_SUBJECTS", "transfer.completed,audit.events").split(",") if s.strip()]
BRONZE = os.getenv("S3_BUCKET_BRONZE", "bronze")


def s3_client():
    return boto3.client(
        "s3",
        endpoint_url=os.environ["S3_ENDPOINT"],
        aws_access_key_id=os.environ["S3_ACCESS_KEY"],
        aws_secret_access_key=os.environ["S3_SECRET_KEY"],
        region_name="us-east-1",
        config=Config(signature_version="s3v4"),
    )


async def main():
    s3 = s3_client()
    nc = await nats.connect(
        os.environ["NATS_URL"],
        name="de-collector",
        max_reconnect_attempts=-1,
        reconnect_time_wait=2,
        connect_timeout=10,
    )
    log.info("terhubung ke NATS %s", os.environ["NATS_URL"])

    async def simpan(msg):
        now = datetime.now(timezone.utc)
        batch = now.strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:8]
        try:
            payload = json.loads(msg.data)
        except Exception:
            payload = {"_raw": msg.data.decode(errors="replace")}
        doc = {
            "_ingested_at": now.isoformat(),
            "_source": msg.subject,
            "_batch_id": batch,
            "payload": payload,
        }
        key = f"{msg.subject}/dt={now.strftime('%Y-%m-%d')}/{batch}.json"
        try:
            await asyncio.to_thread(
                s3.put_object,
                Bucket=BRONZE,
                Key=key,
                Body=json.dumps(doc, ensure_ascii=False).encode(),
                ContentType="application/json",
            )
            log.info("bronze s3://%s/%s", BRONZE, key)
        except Exception as exc:  # fire and forget: kegagalan dicatat, tidak memblokir
            log.error("gagal menulis bronze: %s", exc)

    for subject in SUBJECTS:
        await nc.subscribe(subject, cb=simpan, pending_msgs_limit=10_000)
        log.info("subscribe %s", subject)

    await asyncio.Event().wait()


if __name__ == "__main__":
    asyncio.run(main())
