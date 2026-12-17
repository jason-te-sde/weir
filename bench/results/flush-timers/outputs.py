"""Digest the reference outputs of seeds 1 to 5 under every flaw setting.

Run from the repository root on two commits and compare the printouts:
`uv run python bench/results/flush-timers/outputs.py`. Each line is the seed, the flaw, the first
16 hex digits of a SHA-256 over all four outputs, and the record count of each output.
"""

import hashlib

from weir.core.config import Config, Flaw
from weir.gen.scenario import ScenarioSpec, generate
from weir.reference.runtime import run

TOPICS = ("decisions", "recon", "late", "dlq")

if __name__ == "__main__":
    print("seed flaw sha256[:16] decisions recon late dlq")
    for seed in range(1, 6):
        records = generate(ScenarioSpec(seed), Config(settle_window_ms=7_200_000))
        for flaw in Flaw:
            out = run(records, Config(settle_window_ms=7_200_000, flaw=flaw))
            digest = hashlib.sha256()
            for topic in TOPICS:
                for record in getattr(out, topic):
                    digest.update(topic.encode() + b"\0" + record + b"\n")
            counts = (len(getattr(out, topic)) for topic in TOPICS)
            print(seed, flaw.value, digest.hexdigest()[:16], *counts)
