"""Task 1: landing JSONL -> bronze.ga4_events_raw (site/date replace).

BigQuery JSON export encodes INT64 as strings, so every BIGINT field
(top-level and nested) is cast explicitly; cast(x as bigint) also works
when the value is already numeric. Only the setup-table columns are
selected, in setup order; extra GA4 fields are dropped.
"""
import os, sys
_d = os.getcwd()
while True:
    if os.path.isdir(os.path.join(_d, "src", "web_tracking")):
        sys.path.insert(0, os.path.join(_d, "src")); break
    if os.path.isdir(os.path.join(_d, "files", "src", "web_tracking")):
        sys.path.insert(0, os.path.join(_d, "files", "src")); break
    _parent = os.path.dirname(_d)
    if _parent == _d: break
    _d = _parent

from pyspark.sql import functions as F

from web_tracking.tasks.common import CATALOG, LANDING_BASE, date_list, parse_args, replace_where, spark

# (column, Spark SQL expression, null type if the source column is absent)
BRONZE_EXPRESSIONS = [
    ("event_timestamp", "cast(event_timestamp as bigint)", "bigint"),
    ("event_name", "cast(event_name as string)", "string"),
    ("user_pseudo_id", "cast(user_pseudo_id as string)", "string"),
    ("user_id", "cast(user_id as string)", "string"),
    ("event_params",
     "transform(event_params, x -> named_struct('key', x.key, 'value', named_struct("
     "'string_value', cast(x.value.string_value as string), "
     "'int_value', cast(x.value.int_value as bigint), "
     "'float_value', cast(x.value.float_value as float), "
     "'double_value', cast(x.value.double_value as double))))",
     "array<struct<key:string,value:struct<string_value:string,int_value:bigint,float_value:float,double_value:double>>>"),
    ("user_properties",
     "transform(user_properties, x -> named_struct('key', x.key, 'value', named_struct("
     "'string_value', cast(x.value.string_value as string), "
     "'int_value', cast(x.value.int_value as bigint), "
     "'float_value', cast(x.value.float_value as float), "
     "'double_value', cast(x.value.double_value as double), "
     "'set_timestamp_micros', cast(x.value.set_timestamp_micros as bigint))))",
     "array<struct<key:string,value:struct<string_value:string,int_value:bigint,float_value:float,double_value:double,set_timestamp_micros:bigint>>>"),
    ("device",
     "named_struct('category', cast(device.category as string), "
     "'mobile_brand_name', cast(device.mobile_brand_name as string), "
     "'operating_system', cast(device.operating_system as string), "
     "'web_info', named_struct('browser', cast(device.web_info.browser as string)))",
     "struct<category:string,mobile_brand_name:string,operating_system:string,web_info:struct<browser:string>>"),
    ("geo",
     "named_struct('continent', cast(geo.continent as string), "
     "'country', cast(geo.country as string), "
     "'region', cast(geo.region as string), "
     "'city', cast(geo.city as string))",
     "struct<continent:string,country:string,region:string,city:string>"),
    ("traffic_source",
     "named_struct('name', cast(traffic_source.name as string), "
     "'medium', cast(traffic_source.medium as string), "
     "'source', cast(traffic_source.source as string))",
     "struct<name:string,medium:string,source:string>"),
    ("ecommerce",
     "named_struct('total_item_quantity', cast(ecommerce.total_item_quantity as bigint), "
     "'purchase_revenue_in_usd', cast(ecommerce.purchase_revenue_in_usd as double), "
     "'purchase_revenue', cast(ecommerce.purchase_revenue as double), "
     "'refund_value_in_usd', cast(ecommerce.refund_value_in_usd as double), "
     "'shipping_value_in_usd', cast(ecommerce.shipping_value_in_usd as double), "
     "'tax_value_in_usd', cast(ecommerce.tax_value_in_usd as double), "
     "'unique_items', cast(ecommerce.unique_items as bigint), "
     "'transaction_id', cast(ecommerce.transaction_id as string))",
     "struct<total_item_quantity:bigint,purchase_revenue_in_usd:double,purchase_revenue:double,refund_value_in_usd:double,shipping_value_in_usd:double,tax_value_in_usd:double,unique_items:bigint,transaction_id:string>"),
    ("items",
     "transform(items, x -> named_struct("
     "'item_id', cast(x.item_id as string), "
     "'item_name', cast(x.item_name as string), "
     "'item_brand', cast(x.item_brand as string), "
     "'item_variant', cast(x.item_variant as string), "
     "'item_category', cast(x.item_category as string), "
     "'price_in_usd', cast(x.price_in_usd as double), "
     "'price', cast(x.price as double), "
     "'quantity', cast(x.quantity as bigint), "
     "'item_revenue_in_usd', cast(x.item_revenue_in_usd as double)))",
     "array<struct<item_id:string,item_name:string,item_brand:string,item_variant:string,item_category:string,price_in_usd:double,price:double,quantity:bigint,item_revenue_in_usd:double>>"),
]

BRONZE_COLUMNS = (["site_id", "event_date"]
                  + [name for name, _, _ in BRONZE_EXPRESSIONS]
                  + ["_ingested_at", "_source_file"])


def align_bronze(df, site_id, day, path):
    """Select setup columns in order, casting BQ string INT64s to bigint."""
    present = set(df.columns)
    cols = [F.lit(site_id).alias("site_id"),
            F.to_date(F.lit(day)).alias("event_date")]
    for name, expr, null_type in BRONZE_EXPRESSIONS:
        if name in present:
            cols.append(F.expr(expr).alias(name))
        else:
            cols.append(F.expr(f"cast(null as {null_type})").alias(name))
    cols.append(F.current_timestamp().alias("_ingested_at"))
    cols.append(F.lit(path).alias("_source_file"))
    return df.select(*cols)


def main():
    args = parse_args()
    sp = spark()
    for day in date_list(args.event_date, args.end_date):
        path = f"{LANDING_BASE}/site_id={args.site_id}/event_date={day}/events.jsonl"
        df = align_bronze(sp.read.json(path), args.site_id, day, path)
        replace_where(df, f"{CATALOG}.bronze.ga4_events_raw",
                      f"site_id = '{args.site_id}' AND event_date = DATE '{day}'")
        print(day, df.count())


if __name__ == "__main__":
    main()
