"""BharatBank live feeds with the current wall-clock time, for the real-time questions.

    cards -> bank.cards.live_auth   card_no_hash, account_no, mcc, merchant_city, lat, lon, amount, auth_ts, pos_entry
    upi   -> bank.upi.live          rrn, payer_vpa, payee_vpa, amount, status, response_code, txn_ts

Run inside the workspace container while your streaming job runs:
    python producers/live.py --stream cards          # card fraud (Q14)
    python producers/live.py --stream upi            # UPI health monitoring (Q15)
    python producers/live.py --stream both --seconds 900
    python producers/live.py --stream both --seconds 20 --dry-run

The feeds contain realistic problems for you to detect. Some card events arrive late.
"""
import argparse, csv, glob, json, os, random, sys, time
from datetime import datetime, timedelta, timezone

IST = timezone(timedelta(hours=5, minutes=30))


def now_ist():
    """Indian time, whatever the container's clock zone is (timestamps carry no zone, like the bank's systems)."""
    return datetime.now(IST).replace(tzinfo=None)


ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
ap.add_argument("--stream", choices=["cards", "upi", "both"], default="both")
ap.add_argument("--seconds", type=int, default=0, help="stop after N seconds (0 = run until Ctrl+C)")
ap.add_argument("--data", default=os.environ.get("BANK_DATA", "data/raw"))
ap.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9094"))
ap.add_argument("--seed", type=int, default=11)
ap.add_argument("--dry-run", action="store_true", help="write to _dryrun/ instead of Kafka")
args = ap.parse_args()
rnd = random.Random(args.seed)

CITY_LL = {"MUMBAI": (19.07, 72.88), "PUNE": (18.52, 73.85), "NASHIK": (20.00, 73.79), "AHMEDABAD": (23.02, 72.57),
           "BENGALURU": (12.97, 77.59), "CHENNAI": (13.08, 80.27), "HYDERABAD": (17.39, 78.49), "DELHI": (28.61, 77.21),
           "JAIPUR": (26.91, 75.79), "LUCKNOW": (26.85, 80.95), "KOLKATA": (22.57, 88.36), "BHUBANESWAR": (20.30, 85.82)}
MCCS = ["5411", "5812", "5541", "5311", "5912", "5651", "5999", "4112"]
HANDLES = ["@suryabank", "@kaveribank", "@gangabank", "@narmadabank", "@tapibank"]
CODES_TECH = ["U30", "U68"]
CODES_CUST = ["Z9", "ZM", "XH"]

cards = {}
files = sorted(glob.glob(f"{args.data}/cards/card_transactions_*.csv"))
if files:
    with open(files[-1], encoding="utf-8") as f:
        for r in csv.DictReader(f):
            if r["merchant_city"] in CITY_LL:
                cards[r["card_no_hash"]] = (r["account_no"], r["merchant_city"])
cards = list(cards.items()) or [(f"{i:016x}", (f"0001{i:010d}", "MUMBAI")) for i in range(500)]

if args.dry_run:
    os.makedirs("_dryrun", exist_ok=True)
    outs = {}

    def send(topic, key, row):
        f = outs.setdefault(topic, open(f"_dryrun/{topic}.jsonl", "a", encoding="utf-8"))
        f.write(json.dumps({"key": key, "value": row}) + "\n")

    def flush():
        for f in outs.values():
            f.flush()
else:
    from confluent_kafka import Producer
    prod = Producer({"bootstrap.servers": args.bootstrap, "client.id": "bharatbank-live",
                     "enable.idempotence": True, "acks": "all", "linger.ms": 10})

    def send(topic, key, row):
        while True:
            try:
                prod.produce(topic, key=key.encode(), value=json.dumps(row).encode())
                break
            except BufferError:
                prod.poll(0.5)
        prod.poll(0)

    def flush():
        prod.flush(10)

pending = []          # (release_time, row) for delayed card events
start = time.time()
batches = sent = 0
rrn = 600000000000
print(f"live feed '{args.stream}' -> {'_dryrun/' if args.dry_run else args.bootstrap}. Ctrl+C to stop", flush=True)


def card_row(card, acc, city, now, **kw):
    lat, lon = CITY_LL[city]
    row = {"card_no_hash": card, "account_no": acc, "mcc": rnd.choice(MCCS), "merchant_city": city,
           "lat": round(lat + rnd.uniform(-0.05, 0.05), 4), "lon": round(lon + rnd.uniform(-0.05, 0.05), 4),
           "amount": round(rnd.lognormvariate(6.5, 1.0), 2),
           "auth_ts": (now - timedelta(seconds=rnd.randint(0, 4))).strftime("%Y-%m-%d %H:%M:%S"),
           "pos_entry": rnd.choice(["CHIP", "CONTACTLESS", "CHIP", "ECOM"])}
    row.update(kw)
    return row


try:
    while not args.seconds or time.time() - start < args.seconds:
        now = now_ist()
        if args.stream in ("cards", "both"):
            rows = []
            for _ in range(rnd.randint(25, 45)):
                card, (acc, city) = rnd.choice(cards)
                rows.append(card_row(card, acc, city, now))
            if rnd.random() < 0.12:                      # cloned card: same card, far city, minutes later
                card, (acc, city) = rnd.choice(cards)
                far = rnd.choice([c for c in CITY_LL if c != city])
                gap = rnd.randint(15, 50)
                for c_, ts in ((city, now - timedelta(minutes=gap)), (far, now)):
                    lat, lon = CITY_LL[c_]
                    rows.append(card_row(card, acc, c_, now, mcc=rnd.choice(["5311", "5999", "5732"]), lat=lat, lon=lon,
                                         amount=round(rnd.uniform(4000, 60000), 2), auth_ts=ts.strftime("%Y-%m-%d %H:%M:%S"),
                                         pos_entry=rnd.choice(["CHIP", "MAGSTRIPE"])))
            if rnd.random() < 0.08:                      # looks far away but is online shopping: not fraud
                card, (acc, city) = rnd.choice(cards)
                far = rnd.choice([c for c in CITY_LL if c != city])
                lat, lon = CITY_LL[far]
                rows.append(card_row(card, acc, far, now, mcc="5311", lat=lat, lon=lon,
                                     amount=round(rnd.uniform(300, 5000), 2), auth_ts=now.strftime("%Y-%m-%d %H:%M:%S"),
                                     pos_entry="ECOM"))
            if rnd.random() < 0.05:                      # card testing: many small approvals in seconds
                card, (acc, city) = rnd.choice(cards)
                for _ in range(rnd.randint(6, 10)):
                    rows.append(card_row(card, acc, city, now, mcc="5999", amount=round(rnd.uniform(1, 20), 2), pos_entry="ECOM"))
            for r in rows:                               # about 3% arrive 20-90 seconds late
                if rnd.random() < 0.03:
                    pending.append((time.time() + rnd.randint(20, 90), r))
                else:
                    send("bank.cards.live_auth", r["card_no_hash"], r)
                    sent += 1
            ready = [p for p in pending if p[0] <= time.time()]
            pending = [p for p in pending if p[0] > time.time()]
            for _, r in ready:
                send("bank.cards.live_auth", r["card_no_hash"], r)
                sent += 1
        if args.stream in ("upi", "both"):
            cycle = int(time.time() - start) % 300
            outage = 120 <= cycle < 210                  # one partner bank degrades for 90 s every 5 minutes
            for _ in range(rnd.randint(150, 250)):
                rrn += rnd.randint(1, 9)
                payee_h = rnd.choice(HANDLES)
                status, code = "SUCCESS", "00"
                r = rnd.random()
                if outage and payee_h == "@kaveribank" and r < 0.35:
                    status, code = "FAILED", rnd.choice(CODES_TECH)
                elif r < 0.025:
                    status, code = "FAILED", rnd.choice(CODES_CUST)
                elif r < 0.03:
                    status, code = "FAILED", rnd.choice(CODES_TECH)
                row = {"rrn": str(rrn), "payer_vpa": f"{rnd.randint(100000, 999999)}@bharatbank",
                       "payee_vpa": f"merchant{rnd.randint(1, 400)}{payee_h}", "amount": round(rnd.lognormvariate(5.8, 1.1), 2),
                       "status": status, "response_code": code,
                       "txn_ts": (now - timedelta(seconds=rnd.randint(0, 5))).strftime("%Y-%m-%dT%H:%M:%S+05:30")}
                send("bank.upi.live", row["payer_vpa"], row)
                sent += 1
        batches += 1
        if batches % 15 == 0:
            flush()
            print(f"{now_ist():%H:%M:%S}  {sent} events sent", flush=True)
        time.sleep(2)
except KeyboardInterrupt:
    pass
flush()
print(f"stopped after {sent} events")
