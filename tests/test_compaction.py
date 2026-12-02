import pytest

from homelake.compaction import PartitionStats, first_fit_decreasing, score

MB = 1024 * 1024


def test_ffd_respects_target():
    sizes = {f"f{i}": 10 * MB for i in range(25)}
    bins = first_fit_decreasing(sizes, target=64 * MB)
    assert all(sum(sizes[f] for f in b) <= 64 * MB for b in bins)
    assert sum(len(b) for b in bins) == 24  # 4 bins of 6, last singleton dropped


def test_ffd_drops_singletons():
    assert first_fit_decreasing({"big": 100 * MB, "small": 1 * MB}, target=64 * MB) == []


def test_score_threshold():
    p = PartitionStats("ds", "year=2026", small_files=3, total_files=3, total_bytes=3 * MB)
    assert score(p) == 0.0


@pytest.mark.integration
def test_compaction_does_not_disrupt_queries():
    """E4: loop queries while compacting; expect 0 errors and identical results."""
    pytest.skip("TODO: needs Catalog + Compactor implemented")
