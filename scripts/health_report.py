#!/usr/bin/env python3
import collections
import json
import sys
import urllib.request

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://localhost:8080"

with urllib.request.urlopen(f"{BASE}/api/v1/status") as response:
    status = json.load(response)

with urllib.request.urlopen(f"{BASE}/api/v1/actions?limit=100") as response:
    actions = json.load(response)["actions"]

print(
    f"Nodes ready: {status['nodeSummary']['ready']}/{status['nodeSummary']['total']}, "
    f"unhealthy: {status['nodeSummary']['unhealthy']}"
)
print(
    f"Pods ready: {status['podSummary']['ready']}/{status['podSummary']['total']}, "
    f"unhealthy: {status['podSummary']['unhealthy']}"
)

counts = collections.Counter(
    (action["action"], action["result"]) for action in actions
)
for (action, result), count in counts.most_common():
    print(f"{action:20s} {result:10s} {count}")

print(f"Snapshot: {status['generatedAt']}")
