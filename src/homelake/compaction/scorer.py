"""Which partition to compact next."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass
class PartitionStats:
    dataset: str
    partition: str
    small_files: int  # files below SMALL_FILE_MB
    total_files: int
    total_bytes: int
    reads_recent: int = 0  # from hl.partition_stats


def score(p: PartitionStats, min_small_files: int = 5) -> float:
    """Baseline: number of small files (naive policy, the control in E3).

    INNOVATE(#2) workload-aware policy, to compare against baseline:
        score = small_files * (1 + log1p(reads_recent))
    i.e. compact hot partitions first. EXPLORE extra terms:
      - estimated benefit: files saved ~ total_files - ceil(total_bytes / target)
      - cost: bytes to rewrite (avoid rewriting big cold partitions)
      - cooldown: skip partitions still receiving writes (avoid compact-then-append churn)
    """
    if p.small_files < min_small_files:
        return 0.0
    return float(p.small_files)
