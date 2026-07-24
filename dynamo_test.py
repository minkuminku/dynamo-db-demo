import random
import time
import boto3
from concurrent.futures import ThreadPoolExecutor

ddb = boto3.client("dynamodb")

# ~1 KB per item, so 1 item == 1 WCU
PAD = "x" * 900

STATUSES = ["PENDING"] * 7 + ["SHIPPED", "DELIVERED", "CANCELLED"]
CUSTOMER_POOL = 5000


def make_item(mode, worker_id, n):
    order_id = f"ORD#{worker_id}-{n}-{random.randint(0, 999999)}"
    common = {
        "OrderId": {"S": order_id},
        "Amount": {"N": str(random.randint(100, 9999))},
        "Payload": {"S": PAD},
    }
    if mode == "status":
        return {"Status": {"S": random.choice(STATUSES)}, **common}
    cid = f"CUST#{random.randint(1, CUSTOMER_POOL):05d}"
    return {"CustomerId": {"S": cid}, **common}


def paced_writer(table, mode, worker_id, rate_per_sec, duration_sec):
    """Write at a controlled rate for a fixed duration.

    Pacing is what makes this demo work. Without it, 400 unthrottled
    threads generate tens of thousands of writes per second, both tables
    blow past their provisioned capacity, and you learn nothing about
    partition keys.
    """
    interval = 1.0 / rate_per_sec
    deadline = time.time() + duration_sec
    next_write = time.time()

    ok = 0
    throttled = 0
    n = 0

    while time.time() < deadline:
        now = time.time()
        if now < next_write:
            time.sleep(next_write - now)
        next_write += interval

        try:
            ddb.put_item(TableName=table, Item=make_item(mode, worker_id, n))
            ok += 1
        except ddb.exceptions.ProvisionedThroughputExceededException:
            throttled += 1
        except Exception:
            throttled += 1
        n += 1

    return ok, throttled


def lambda_handler(event, context):
    table = event["table"]
    mode = event["mode"]                                  # "status" | "customer"
    worker_id = event.get("worker_id", 0)

    threads = int(event.get("threads", 4))                # per Lambda
    rate_per_thread = int(event.get("rate_per_thread", 60))   # writes/sec
    duration = int(event.get("duration", 90))             # seconds

    start = time.time()
    with ThreadPoolExecutor(max_workers=threads) as pool:
        futures = [
            pool.submit(paced_writer, table, mode,
                        f"{worker_id}-{t}", rate_per_thread, duration)
            for t in range(threads)
        ]
        results = [f.result() for f in futures]

    ok = sum(r[0] for r in results)
    throttled = sum(r[1] for r in results)
    elapsed = round(time.time() - start, 2)

    return {
        "table": table,
        "written": ok,
        "throttled": throttled,
        "seconds": elapsed,
        "actual_writes_per_sec": round(ok / elapsed, 1) if elapsed else 0,
    }
