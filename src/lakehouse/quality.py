def check_reconciliation(
    bronze_count: int,
    valid_count: int,
    duplicates_dropped: int,
    rejected_count: int,
):
    accounted_records = (
        valid_count + duplicates_dropped + rejected_count
    )

    if bronze_count != accounted_records:
        raise ValueError(
            f"Reconciliation failed! "
            f"Bronze: {bronze_count}, "
            f"Accounted: {accounted_records}"
        )

    print("Reconciliation passed!")
    print("Bronze records:", bronze_count)
    print("Unique valid records:", valid_count)
    print("Duplicates dropped:", duplicates_dropped)
    print("Rejected records:", rejected_count)

if __name__ == "__main__":
    import argparse
    import json
    from pathlib import Path

    parser = argparse.ArgumentParser()
    parser.add_argument("--month", required=True)
    args = parser.parse_args()

    metrics_path = Path("data/run_metrics") / f"{args.month}.json"
    metrics = json.loads(metrics_path.read_text())

    check_reconciliation(
        bronze_count=metrics["bronze_count"],
        valid_count=metrics["valid_count"],
        duplicates_dropped=metrics["duplicates_dropped"],
        rejected_count=metrics["rejected_count"],
    )