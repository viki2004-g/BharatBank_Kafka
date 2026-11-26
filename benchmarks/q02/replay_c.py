"""BharatBank source-system replayer: plays the dataset into Kafka as if the bank's systems were live.

Five source systems are merged in event-time order and replayed on a simulated clock:

    source   topic                    key            from
    txn      bank.core.txn            account_no     core/transactions/transactions_YYYY-MM-DD.csv
    upi      bank.upi.switch          account_no     upi_switch/upi_YYYY-MM-DD.json
    cards    bank.cards.auth          card_no_hash   cards/card_transactions_YYYY-MM.csv
    cdc      bank.core.account_cdc    account_no     core/account_changes/account_changes_YYYY-MM-DD.json
    emi      bank.loans.emi_payments  loan_id        loans/emi_payments.csv

Like real upstream systems, the feed is not perfect (see --no-chaos): a few messages are sent twice,
some arrive late, a handful are broken (and re-sent correctly later), and the core banking feed changes its schema part-way through.

Examples (inside the workspace container: docker compose exec workspace bash):
    python producers/replay.py                                   # all of October 2026, 1 day per minute
    python producers/replay.py --from 2026-10-01 --to 2026-10-03 --speed 0     # as fast as possible
    python producers/replay.py --sources txn,cdc --speed 360     # 1 day every 4 minutes
    python producers/replay.py --dry-run --speed 0               # no Kafka: writes to _dryrun/<topic>.jsonl
"""
import argparse, csv, glob, heapq, itertools, json, os, random, sys, time
from datetime import date, datetime, timedelta

TOPICS = {"txn": "bench.q02.c.core.txn", "upi": "bench.q02.c.upi.switch", "cards": "bench.q02.c.cards.auth",
          "cdc": "bench.q02.c.core.account_cdc", "emi": "bench.q02.c.loans.emi_payments"}
SOURCE_SYSTEM = {"txn": "finacle-cbs", "upi": "npci-upi-switch", "cards": "card-auth-host",
                 "cdc": "finacle-cdc", "emi": "loan-mgmt"}
SCHEMA_V2_FROM = datetime(2026, 10, 20)      # core banking upgrade: txn messages gain two fields

ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
ap.add_argument("--data", default=os.environ.get("BANK_DATA", "data/raw"), help="folder with the BharatBank raw files")
ap.add_argument("--from", dest="date_from", default="2026-10-01")
ap.add_argument("--to", dest="date_to", default="2026-10-31", help="inclusive")
ap.add_argument("--sources", default="txn,upi,cards,cdc,emi")
ap.add_argument("--speed", type=float, default=1440,
                help="simulated seconds per real second (1440 = one day per minute; 0 = no waiting)")
ap.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9094"))
ap.add_argument("--seed", type=int, default=42)
ap.add_argument("--no-chaos", action="store_true", help="send a clean feed (no duplicates, late or broken messages)")
ap.add_argument("--dry-run", action="store_true", help="do not connect to Kafka; write messages to _dryrun/")
args = ap.parse_args()

d_from = date.fromisoformat(args.date_from)
d_to = date.fromisoformat(args.date_to)
sources = [s.strip() for s in args.sources.split(",") if s.strip()]
for s in sources:
    if s not in TOPICS:
        sys.exit(f"unknown source {s!r}; choose from {', '.join(TOPICS)}")
rnd = random.Random(args.seed)
CHAOS = not args.no_chaos


def days():
    d = d_from
    while d <= d_to:
        yield d
        d += timedelta(days=1)


def parse_ts(s):
    s = s.replace("T", " ")[:19]
    return datetime.strptime(s, "%Y-%m-%d %H:%M:%S")


def in_range(dt):
    return d_from <= dt.date() <= d_to


# ---------------- readers: each yields (event_time, key, record) in event-time order ----------------
def read_txn():
    for d in days():
        p = f"{args.data}/core/transactions/transactions_{d.isoformat()}.csv"
        if not os.path.exists(p):
            continue
        with open(p, encoding="utf-8", newline="") as f:
            rows = list(csv.DictReader(f))
        rows.sort(key=lambda r: r["txn_ts"])
        for r in rows:
            yield parse_ts(r["txn_ts"]), r["account_no"], r       # amounts stay strings, exactly as the CBS sends them


def read_upi():
    for d in days():
        p = f"{args.data}/upi_switch/upi_{d.isoformat()}.json"
        if not os.path.exists(p):
            continue
        with open(p, encoding="utf-8") as f:
            rows = [json.loads(l) for l in f if l.strip()]
        rows.sort(key=lambda r: r["txn_ts"])
        for r in rows:
            yield parse_ts(r["txn_ts"]), r["account_no"], r


def read_cards():
    months = sorted({(d.year, d.month) for d in days()})
    for y, m in months:
        p = f"{args.data}/cards/card_transactions_{y}-{m:02d}.csv"
        if not os.path.exists(p):
            continue
        with open(p, encoding="utf-8", newline="") as f:
            rows = [r for r in csv.DictReader(f) if in_range(parse_ts(r["auth_ts"]))]
        rows.sort(key=lambda r: r["auth_ts"])
        for r in rows:
            yield parse_ts(r["auth_ts"]), r["card_no_hash"], r


def read_cdc():
    for d in days():
        p = f"{args.data}/core/account_changes/account_changes_{d.isoformat()}.json"
        if not os.path.exists(p):
            continue
        with open(p, encoding="utf-8") as f:
            rows = [json.loads(l) for l in f if l.strip()]
        rows.sort(key=lambda r: r["change_ts"])
        for r in rows:
            yield parse_ts(r["change_ts"]), r["account_no"], r


def read_emi():
    p = f"{args.data}/loans/emi_payments.csv"
    if not os.path.exists(p):
        return
    with open(p, encoding="utf-8", newline="") as f:
        rows = [r for r in csv.DictReader(f) if d_from <= date.fromisoformat(r["paid_date"]) <= d_to]
    rows.sort(key=lambda r: (r["paid_date"], r["payment_id"]))
    for r in rows:
        # the loan system posts ACH/NACH files in the morning, other modes through the day
        sec = int(r["payment_id"][1:]) % 36000
        ts = datetime.fromisoformat(r["paid_date"]) + timedelta(hours=9, seconds=sec if r["mode"] != "ACH" else sec % 1800)
        yield ts, r["loan_id"], r


READERS = {"txn": read_txn, "upi": read_upi, "cards": read_cards, "cdc": read_cdc, "emi": read_emi}


def tagged(src):
    for ts, key, rec in READERS[src]():
        yield ts, src, key, rec


# ---------------- chaos: what real upstream systems do ----------------
LATE_P = {"txn": 0.008, "upi": 0.02, "cards": 0.01, "cdc": 0.03, "emi": 0.0}
DUP_P = {"txn": 0.003, "upi": 0.004, "cards": 0.003, "cdc": 0.03, "emi": 0.002}
POISON_P = 0.0004


def poison(src, rec):
    """Return a broken message body (bytes) the way real producers break them."""
    kind = rnd.choice(["truncated", "bad_amount", "missing_key", "not_json", "bad_op" if src == "cdc" else "bad_ts"])
    r = dict(rec)
    if kind == "truncated":
        s = json.dumps(r)
        return s[: rnd.randint(10, max(11, len(s) - 5))].encode(), kind
    if kind == "bad_amount" and "amount" in r:
        r["amount"] = f"{float(r['amount']):,.2f}"          # "1,23,456.00"-style text with a comma
    elif kind == "missing_key":
        for k in ("account_no", "card_no_hash", "loan_id"):
            r.pop(k, None)
    elif kind == "not_json":
        return f"ERR|{src}|{rnd.randint(1, 10**9)}|RETRY_LATER".encode(), kind
    elif kind == "bad_op":
        r["op"] = "X"
    elif kind == "bad_ts":
        for k in ("txn_ts", "auth_ts"):
            if k in r:
                r[k] = r[k].replace("-", "/", 2)          # 2026/10/05 10:00:00
    return json.dumps(r).encode(), kind


def build_value(src, ts, rec):
    r = dict(rec)
    version = "1"
    if src == "txn" and ts >= SCHEMA_V2_FROM:
        version = "2"
        r["source_branch"] = r["account_no"][:4]
        r["txn_ref"] = r["narration"].split("/")[1] if r["channel"] in ("UPI", "IMPS", "NEFT", "RTGS") and "/" in r["narration"] else None
    return json.dumps(r).encode(), version


# ---------------- sinks ----------------
class DryRunSink:
    def __init__(self):
        os.makedirs("_dryrun", exist_ok=True)
        self.files = {}

    def send(self, topic, key, value, headers):
        f = self.files.get(topic)
        if f is None:
            f = self.files[topic] = open(f"_dryrun/{topic}.jsonl", "w", encoding="utf-8")
        f.write(json.dumps({"key": key, "headers": {k: v.decode() for k, v in headers},
                            "value": value.decode(errors="replace")}) + "\n")

    def poll(self):
        pass

    def close(self):
        for f in self.files.values():
            f.close()
        return 0


class KafkaSink:
    def __init__(self, bootstrap):
        from confluent_kafka import Producer
        self.errors = 0
        self.p = Producer({
            "bootstrap.servers": bootstrap,
            "client.id": "bharatbank-replay",
            "enable.idempotence": True,       # no duplicates from the producer's own retries
            "acks": "all",
            "linger.ms": 50,
            "batch.size": 131072,
            "compression.type": "zstd",
        })

    def _cb(self, err, msg):
        if err is not None:
            self.errors += 1
            if self.errors <= 5:
                print("delivery failed:", err, file=sys.stderr)

    def send(self, topic, key, value, headers):
        while True:
            try:
                self.p.produce(topic, key=key.encode() if key else None, value=value, headers=headers, on_delivery=self._cb)
                break
            except BufferError:
                self.p.poll(0.5)              # local queue full: wait for deliveries
        self.p.poll(0)

    def poll(self):
        self.p.poll(0)

    def close(self):
        left = self.p.flush(30)
        return self.errors + left


sink = DryRunSink() if args.dry_run else KafkaSink(args.bootstrap)

# ---------------- main loop on a simulated clock ----------------
stream = heapq.merge(*(tagged(s) for s in sources), key=lambda x: x[0])
pending = []                  # (release_sim_time, seq, item) for late and duplicate messages
seq = itertools.count()
stats = {s: {"sent": 0, "dup": 0, "late": 0, "poison": 0, "v2": 0} for s in sources}
sim0 = datetime.combine(d_from, datetime.min.time())
real0 = time.monotonic()
last_report = time.monotonic()


def emit(item, sim_now):
    ts, src, key, rec, flag = item
    topic = TOPICS[src]
    value, version = build_value(src, ts, rec)
    if flag == "poison":
        value, kind = poison(src, rec)
    headers = [("source_system", SOURCE_SYSTEM[src].encode()), ("schema_version", version.encode()),
               ("sent_at", sim_now.strftime("%Y-%m-%dT%H:%M:%S").encode())]
    sink.send(topic, key, value, headers)
    st = stats[src]
    st["sent"] += 1
    st["v2"] += version == "2"


def wait_until(sim_t):
    if args.speed <= 0:
        return
    target = real0 + (sim_t - sim0).total_seconds() / args.speed
    delay = target - time.monotonic()
    while delay > 0:
        time.sleep(min(delay, 0.5))
        sink.poll()
        delay = target - time.monotonic()


def report(sim_now, force=False):
    global last_report
    if force or time.monotonic() - last_report >= 10:
        last_report = time.monotonic()
        parts = ", ".join(f"{s}={v['sent']}" for s, v in stats.items())
        print(f"[sim {sim_now:%Y-%m-%d %H:%M}] sent: {parts}", flush=True)


print(f"replaying {', '.join(sources)} from {d_from} to {d_to} at speed {args.speed:g}"
      f" -> {'_dryrun/' if args.dry_run else args.bootstrap}  (chaos {'on' if CHAOS else 'off'})", flush=True)
sim_now = sim0
try:
    for ts, src, key, rec in stream:
        # release held-back messages whose time has come
        while pending and pending[0][0] <= ts:
            rel, _, item = heapq.heappop(pending)
            wait_until(rel)
            emit(item, rel)
        wait_until(ts)
        sim_now = ts
        flag = None
        if CHAOS:
            if rnd.random() < POISON_P:
                flag = "poison"
                stats[src]["poison"] += 1
                # the upstream team notices and re-sends the correct message 10-90 minutes later
                heapq.heappush(pending, (ts + timedelta(minutes=rnd.randint(10, 90)), next(seq), (ts, src, key, rec, None)))
            elif rnd.random() < LATE_P[src]:
                minutes = rnd.randint(5, 45) if src != "cdc" else rnd.randint(30, 180)
                heapq.heappush(pending, (ts + timedelta(minutes=minutes), next(seq), (ts, src, key, rec, None)))
                stats[src]["late"] += 1
                continue
        emit((ts, src, key, rec, flag), ts)
        if CHAOS and flag is None and rnd.random() < DUP_P[src]:
            # upstream retry after a timeout: the same business event is sent again a little later
            heapq.heappush(pending, (ts + timedelta(seconds=rnd.randint(1, 300)), next(seq), (ts, src, key, rec, None)))
            stats[src]["dup"] += 1
        report(sim_now)
    while pending:
        rel, _, item = heapq.heappop(pending)
        wait_until(rel)
        emit(item, rel)
except KeyboardInterrupt:
    print("stopping (Ctrl+C)")
failed = sink.close()
report(sim_now, force=True)
print("summary:")
for s, v in stats.items():
    print(f"  {TOPICS[s]:<26} sent {v['sent']:>7}  duplicates {v['dup']:>4}  late {v['late']:>4}  broken {v['poison']:>3}"
          + (f"  schema v2 {v['v2']}" if s == "txn" else ""))
if failed:
    print(f"WARNING: {failed} messages were not delivered", file=sys.stderr)
    sys.exit(1)
