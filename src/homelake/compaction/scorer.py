"""Which partition to compact next."""

from __future__ import annotations

import math
from dataclasses import dataclass

POLICIES = ("workload", "baseline")


@dataclass
class PartitionStats:
    dataset: str
    partition: str
    small_files: int  # files below SMALL_FILE_MB
    total_files: int
    total_bytes: int
    reads_recent: float = 0.0  # decayed read count, from hl.partition_stats


def score(p: PartitionStats, min_small_files: int = 5, policy: str = "workload") -> float:
    """How much compacting this partition is worth now; 0 = leave it alone.

    baseline: number of small files (naive policy, the control in E3).
    workload: small_files * (1 + log1p(reads_recent)), i.e. hot partitions first:
        they are the ones whose queries pay for opening many small files. log1p
        keeps a very hot partition from starving all others.

    EXPLORE extra terms:
      - estimated benefit: files saved ~ total_files - ceil(total_bytes / target)
      - cost: bytes to rewrite (avoid rewriting big cold partitions)
      - cooldown: skip partitions still receiving writes (avoid compact-then-append churn)
    """
    if policy not in POLICIES:
        raise ValueError(f"unknown policy '{policy}' (choose from {', '.join(POLICIES)})")
    if p.small_files < min_small_files:
        return 0.0
    if policy == "baseline":
        return float(p.small_files)
    return p.small_files * (1 + math.log1p(p.reads_recent))
