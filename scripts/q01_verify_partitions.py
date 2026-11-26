from collections import defaultdict, Counter

account_partitions = defaultdict(set)
account_counts = Counter()
partition_counts = Counter()
account_offsets = defaultdict(list)

total_records = 0
missing_keys = 0

with open("docs/q01_all_transaction_keys.txt") as file:
    for line in file:

        partition_text, offset_text, account = (
            line.rstrip("\n").split("\t", 2)
        )

        partition = int(partition_text.split(":")[1])
        offset = int(offset_text.split(":")[1])

        total_records += 1
        partition_counts[partition] += 1

        if account in ("", "null"):
            missing_keys += 1
            continue

        account_partitions[account].add(partition)
        account_counts[account] += 1
        account_offsets[account].append(offset)

violations = {
    account: partitions
    for account, partitions in account_partitions.items()
    if len(partitions) > 1
}

print("=" * 60)
print("BHARATBANK PARTITION KEY VERIFICATION")
print("=" * 60)

print("Total records:", total_records)
print("Unique account keys:", len(account_partitions))
print("Missing keys:", missing_keys)
print("Partition violations:", len(violations))

print("\nPARTITION DISTRIBUTION")

for partition, count in sorted(partition_counts.items()):
    print(f"Partition {partition}: {count} messages")

print("\nTOP 10 ACCOUNTS BY TRANSACTION MESSAGE COUNT")

for account, count in account_counts.most_common(10):

    partitions = sorted(account_partitions[account])
    offsets = sorted(account_offsets[account])

    print(
        f"Account: {account} | "
        f"Messages: {count} | "
        f"Partitions: {partitions} | "
        f"Sample offsets: {offsets[:5]}"
    )

print("\nVERIFICATION RESULT")

if violations:
    print("FAIL: Some account keys span multiple partitions.")

    for account, partitions in violations.items():
        print(account, sorted(partitions))

elif total_records != 8555 or missing_keys:
    print("INCOMPLETE: Check record count or missing keys.")

else:
    print("PASS: All 8555 records verified.")
    print("Every account key belongs to exactly one partition.")

print("=" * 60)
