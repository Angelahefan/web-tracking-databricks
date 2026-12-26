"""Task 4: DQ gate. Fails the Job before Gold on hard failures."""
import os
import sys

_d = os.getcwd()
while True:
    if os.path.isdir(os.path.join(_d, "src", "web_tracking")):
        sys.path.insert(0, os.path.join(_d, "src")); break
    if os.path.isdir(os.path.join(_d, "files", "src", "web_tracking")):
        sys.path.insert(0, os.path.join(_d, "files", "src")); break
    _parent = os.path.dirname(_d)
    if _parent == _d: break
    _d = _parent

from web_tracking.tasks.common import CATALOG, parse_args, spark


def main():
    args = parse_args()
    sp = spark()
    bronze = sp.sql(f"SELECT count(*) c FROM {CATALOG}.bronze.ga4_events_raw WHERE site_id='{args.site_id}'").first().c
    silver = sp.sql(f"SELECT count(*) c, coalesce(sum(CASE WHEN event_name IS NULL THEN 1 ELSE 0 END), 0) nulls, "
                    f"coalesce(sum(CASE WHEN user_pseudo_id IS NULL THEN 1 ELSE 0 END), 0) empty_id FROM {CATALOG}.silver.ga4_events "
                    f"WHERE site_id='{args.site_id}'").first()
    print(f"bronze={bronze} silver={silver.c} null_event_name={silver.nulls} empty_id={silver.empty_id}")
    assert bronze == silver.c, "bronze/silver count mismatch"
    assert silver.nulls == 0, "null event_name"


if __name__ == "__main__":
    main()
