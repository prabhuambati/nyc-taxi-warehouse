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