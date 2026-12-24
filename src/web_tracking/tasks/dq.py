"""Task 4: DQ gate. Fails the Job before Gold on hard failures."""

from web_tracking.tasks.common import CATALOG, parse_args, spark


def main():
    args = parse_args()
    sp = spark()
    bronze = sp.sql(f"SELECT count(*) c FROM {CATALOG}.bronze.ga4_events_raw WHERE site_id='{args.site_id}'").first().c
    silver = sp.sql(f"SELECT count(*) c, count_if(event_name IS NULL) nulls, "
                    f"count_if(user_pseudo_id IS NULL) empty_id FROM {CATALOG}.silver.ga4_events "
                    f"WHERE site_id='{args.site_id}'").first()
    print(f"bronze={bronze} silver={silver.c} null_event_name={silver.nulls} empty_id={silver.empty_id}")
    assert bronze == silver.c, "bronze/silver count mismatch"
    assert silver.nulls == 0, "null event_name"


if __name__ == "__main__":
    main()
