"""Inside the image, beside `kite serve` in development: calls the examples of every capability that only reads, over
REST, as somebody who may do everything. Says how many answered; a refusal is an answer too."""

import json
import sys
import time
import urllib.error
import urllib.request
from collections import Counter

from kite_kernel import REGISTRY
from kite_runtime.bootstrap import load_plugins

HERE = "http://127.0.0.1:8080"
WHO = {"content-type": "application/json", "x-kite-principal": "ana", "x-kite-roles": "steward,administrator",
       "x-kite-purpose": "operations"}  # fmt: skip

for _ in range(90):
    try:
        urllib.request.urlopen(f"{HERE}/healthz", timeout=5).read()
        break
    except OSError:
        time.sleep(2)
else:
    sys.exit("Kite does not answer")
load_plugins()
came = Counter[int]()
for name, capability in sorted(REGISTRY.capabilities.items()):
    if capability.effect != "read":
        continue
    for example in capability.examples[:1]:
        request = urllib.request.Request(f"{HERE}/v1/{name.replace('.', '/')}", json.dumps(example).encode(), WHO)
        try:
            with urllib.request.urlopen(request, timeout=90) as answer:
                answer.read()
                came[answer.status] += 1
        except urllib.error.HTTPError as e:
            came[e.code] += 1
        except OSError:
            came[0] += 1
for path in ("/", "/docs", "/openapi.json", "/.well-known/agent-card.json"):
    try:
        came[urllib.request.urlopen(HERE + path, timeout=30).status] += 1
    except urllib.error.HTTPError as e:
        came[e.code] += 1
print(f"{sum(came.values())} calls, by status {dict(sorted(came.items()))}")
