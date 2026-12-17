
import pytest

from lakehouse.quality import check_reconciliation


def test_reconciliation_passes():
    check_reconciliation(
        bronze_count=100,
        valid_count=80,
        duplicates_dropped=5,
        rejected_count=15,
    )


def test_reconciliation_fails():
    with pytest.raises(ValueError, match="Reconciliation failed"):
        check_reconciliation(
            bronze_count=100,
            valid_count=80,
            duplicates_dropped=5,
            rejected_count=10,
        )


def test_reconciliation_with_zero_duplicates():
    check_reconciliation(
        bronze_count=100,
        valid_count=85,
        duplicates_dropped=0,
        rejected_count=15,
    )
