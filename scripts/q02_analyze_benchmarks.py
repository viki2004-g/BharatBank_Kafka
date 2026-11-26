import json
import re
from pathlib import Path
from collections import defaultdict

base = Path("docs/benchmarks")

# Calculate message counts from Kafka offsets
counts = defaultdict(int)

for line in (base / "offsets.txt").read_text().splitlines():
    topic, partition, offset = line.rsplit(":", 2)
    test = topic.split(".")[2]
    counts[test] += int(offset)

# Extract Kafka storage information
raw = (base / "storage.txt").read_text()
data = json.loads(raw[raw.index("{"):])

sizes = defaultdict(int)

for broker in data["brokers"]:
    for logdir in broker["logDirs"]:
        for partition in logdir["partitions"]:
            name = partition["partition"]

            if name.startswith("bench.q02."):
                test = name.split(".")[2]
                sizes[test] += partition["size"]

# Producer configurations
configs = {
    "a": ("None", 0),
    "b": ("LZ4", 20),
    "c": ("ZSTD", 50)
}

baseline = sizes["a"]

if baseline <= 0:
    raise ValueError("Baseline storage size is missing")

print("=" * 95)
print("BHARATBANK KAFKA PRODUCER BENCHMARK")
print("=" * 95)

print(f"{'Test':<6}{'Codec':<10}{'Linger':<10}"
      f"{'Messages':<12}{'Time(s)':<10}"
      f"{'Msg/sec':<12}{'Size MiB':<12}{'Savings %'}")

for test, (codec, linger) in configs.items():

    log = (base / f"test_{test}.log").read_text()

    match = re.search(r"real\s+(\d+)m([\d.]+)s", log)

    seconds = int(match.group(1)) * 60 + float(match.group(2))

    throughput = counts[test] / seconds
    size_mib = sizes[test] / (1024 ** 2)
    savings = (baseline - sizes[test]) / baseline * 100

    print(f"{test.upper():<6}{codec:<10}{linger:<10}"
          f"{counts[test]:<12}{seconds:<10.3f}"
          f"{throughput:<12.2f}{size_mib:<12.3f}"
          f"{savings:.2f}%")

print("=" * 95)

print("\nDelivery verification:")

for test in configs:
    status = "PASS" if counts[test] == 16689 else "FAIL"
    print(f"Test {test.upper()}: {status}")

print("\nTotal benchmark messages:", sum(counts.values()))

print("\nRaw Kafka log sizes in bytes:")

for test in configs:
    print(f"Test {test.upper()}: {sizes[test]:,} bytes")

