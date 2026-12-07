"""Terbitkan event contoh ke NATS - HANYA untuk uji lokal bila aplikasi sumber tidak berjalan.

Pemakaian:
    pip install nats-py
    python scripts/publish_contoh_event.py --nats nats://localhost:4222 --jumlah 20
"""
import argparse
import asyncio
import json
import random
import uuid
from datetime import datetime, timezone

import nats


async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--nats", default="nats://localhost:4222")
    ap.add_argument("--jumlah", type=int, default=20)
    args = ap.parse_args()

    nc = await nats.connect(args.nats)
    for i in range(args.jumlah):
        rid = str(uuid.uuid4())
        jumlah = random.choice([10_000, 25_000, 50_000, 100_000, 250_000, 1_000_000])
        dari, ke = random.randint(1, 5), random.randint(1, 5)
        while ke == dari:
            ke = random.randint(1, 5)
        waktu = datetime.now(timezone.utc).isoformat()
        await nc.publish(
            "transfer.completed",
            json.dumps(
                {"transaksi_id": 1000 + i, "dari_rekening_id": dari, "ke_rekening_id": ke,
                 "jumlah": jumlah, "request_id": rid, "waktu": waktu}
            ).encode(),
        )
        await nc.publish(
            "audit.events",
            json.dumps(
                {"request_id": rid, "service": "transaksi", "actor": "Zaki", "source_ip": "172.18.0.5:5555",
                 "action": "transfer.sukses", "entity": "transaksi", "entity_id": str(1000 + i),
                 "before": None, "after": {"jumlah": jumlah}, "outcome": "sukses"}
            ).encode(),
        )
    await nc.flush()
    await nc.close()
    print(f"{args.jumlah} pasang event dikirim ke {args.nats}")


if __name__ == "__main__":
    asyncio.run(main())
