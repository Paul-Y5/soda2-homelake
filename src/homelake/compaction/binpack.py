"""Group small files into bins of ~target size; each bin becomes one output Parquet file."""

from __future__ import annotations


def first_fit_decreasing(sizes: dict[str, int], target: int) -> list[list[str]]:
    """Classic FFD bin packing (baseline).

    Returns groups of file paths; singletons are dropped (nothing to merge).

    INNOVATE(#3) / EXPLORE:
      - Parquet output size != sum of input sizes (compression changes): calibrate
        with a ratio learned from previous compactions.
      - Sort inputs by a clustering key before writing (Z-order / sort by time) so the
        new file also improves min/max pruning — compaction as *layout optimization*.
      - Compare FFD vs worst-fit vs naive "concat everything" in E3 (file count,
        size variance, query latency).
    """
    bins: list[tuple[int, list[str]]] = []
    for path, size in sorted(sizes.items(), key=lambda kv: kv[1], reverse=True):
        for i, (used, files) in enumerate(bins):
            if used + size <= target:
                bins[i] = (used + size, [*files, path])
                break
        else:
            bins.append((size, [path]))
    return [files for _, files in bins if len(files) > 1]
