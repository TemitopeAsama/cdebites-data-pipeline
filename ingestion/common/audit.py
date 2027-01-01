from datetime import datetime, timezone


def add_audit_columns(
    df, source_system, source_object, logical_date, run_id, attempt_number=1
):
    """Keep the day the data belongs to separate from the day we loaded it."""
    reserved = {
        "source_system",
        "source_object",
        "run_id",
        "ingested_at",
        "attempt_number",
        "logical_date",
    }
    collisions = reserved.intersection(df.columns)
    if collisions:
        raise ValueError(
            f"Source columns conflict with audit fields: {sorted(collisions)}"
        )
    df = df.copy()
    df["ingested_at"] = datetime.now(timezone.utc)
    df["run_id"] = run_id
    df["source_system"] = source_system
    df["source_object"] = source_object
    df["logical_date"] = logical_date
    df["attempt_number"] = attempt_number

    return df
