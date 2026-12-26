"""Schema-aware Bronze alignment expressions (pure Python, no Spark).

BigQuery JSON export has two quirks this handles:
1. INT64 values are encoded as strings -> every BIGINT field is cast
   (cast(x as bigint) also works when the value is already numeric).
2. All-null fields are omitted entirely, at any nesting level
   (2026-12-26 run: ecommerce had no refund_value_in_usd /
   shipping_value_in_usd). Referencing a missing struct field fails
   analysis, so expressions are built from the actual df.schema:
   any target field absent from the source becomes a typed NULL
   instead of a field reference.

Target schema mirrors setup/setup_unity_catalog.sql bronze.ga4_events_raw
(minus site_id/event_date/_ingested_at/_source_file, added by ingest).

Masking is applied in these expressions (web_tracking.masking), so
Bronze never stores the original user_pseudo_id/user_id, the
page_location query string, or geo region/city.
"""

from web_tracking.masking import UTM_KEYS, sql_hash_expr, sql_strip_url_query, sql_utm_expr

# (name, type) where type is a primitive name, ("struct", [fields])
# or ("array", [element fields]).
_VALUE_FIELDS = [
    ("string_value", "string"),
    ("int_value", "bigint"),
    ("float_value", "float"),
    ("double_value", "double"),
]

BRONZE_TARGET = [
    ("event_timestamp", "bigint"),
    ("event_name", "string"),
    ("user_pseudo_id", "string"),
    ("user_id", "string"),
    ("event_params", ("array", [
        ("key", "string"),
        ("value", ("struct", _VALUE_FIELDS)),
    ])),
    ("user_properties", ("array", [
        ("key", "string"),
        ("value", ("struct", _VALUE_FIELDS + [("set_timestamp_micros", "bigint")])),
    ])),
    ("device", ("struct", [
        ("category", "string"),
        ("mobile_brand_name", "string"),
        ("operating_system", "string"),
        ("web_info", ("struct", [("browser", "string")])),
    ])),
    ("geo", ("struct", [
        ("continent", "string"),
        ("country", "string"),
        ("region", "string"),
        ("city", "string"),
    ])),
    ("traffic_source", ("struct", [
        ("name", "string"),
        ("medium", "string"),
        ("source", "string"),
    ])),
    ("ecommerce", ("struct", [
        ("total_item_quantity", "bigint"),
        ("purchase_revenue_in_usd", "double"),
        ("purchase_revenue", "double"),
        ("refund_value_in_usd", "double"),
        ("shipping_value_in_usd", "double"),
        ("tax_value_in_usd", "double"),
        ("unique_items", "bigint"),
        ("transaction_id", "string"),
    ])),
    ("utm_source", "string"),
    ("utm_medium", "string"),
    ("utm_campaign", "string"),
    ("items", ("array", [
        ("item_id", "string"),
        ("item_name", "string"),
        ("item_brand", "string"),
        ("item_variant", "string"),
        ("item_category", "string"),
        ("price_in_usd", "double"),
        ("price", "double"),
        ("quantity", "bigint"),
        ("item_revenue_in_usd", "double"),
    ])),
]

BRONZE_COLUMNS = (["site_id", "event_date"]
                  + [name for name, _ in BRONZE_TARGET]
                  + ["_ingested_at", "_source_file"])


def sql_type(target_type):
    """Render a target type as a Spark SQL type string."""
    if isinstance(target_type, str):
        return target_type
    kind, fields = target_type
    inner = ",".join(f"{name}:{sql_type(t)}" for name, t in fields)
    if kind == "struct":
        return f"struct<{inner}>"
    return f"array<struct<{inner}>>"


def _normalize(source_type):
    """Normalize a Spark data type (or plain dict/tuple/str for tests).

    Returns: dict of field -> node for structs, ("array", element node)
    for arrays, a string for primitives, None if absent.
    """
    if source_type is None:
        return None
    if isinstance(source_type, dict):
        return {name: _normalize(t) for name, t in source_type.items()}
    if isinstance(source_type, tuple) and source_type and source_type[0] == "array":
        return ("array", _normalize(source_type[1]))
    if isinstance(source_type, str):
        return source_type
    if hasattr(source_type, "fields"):  # StructType
        return {f.name: _normalize(f.dataType) for f in source_type.fields}
    if hasattr(source_type, "elementType"):  # ArrayType
        return ("array", _normalize(source_type.elementType))
    return "primitive"


def _lookup(source_fields, name):
    """Case-insensitive field lookup; None when absent."""
    if not isinstance(source_fields, dict):
        return None
    if name in source_fields:
        return source_fields[name]
    lowered = {k.lower(): v for k, v in source_fields.items()}
    return lowered.get(name.lower())


def _build_expr(path, target_type, source_node, depth=0, column=None):
    if source_node is None:
        return f"cast(null as {sql_type(target_type)})"
    if isinstance(target_type, str):
        if path in ("user_pseudo_id", "user_id"):
            return sql_hash_expr(path)
        if path in ("geo.region", "geo.city"):
            return "cast(null as string)"
        if column == "event_params" and path == "x.value.string_value":
            stripped = sql_strip_url_query("x.value.string_value")
            return (f"CASE WHEN x.key = 'page_location' THEN {stripped} "
                    f"ELSE cast(x.value.string_value as string) END")
        return f"cast({path} as {target_type})"
    kind, fields = target_type
    if kind == "struct":
        parts = [f"'{name}', {_build_expr(f'{path}.{name}', t, _lookup(source_node, name), depth, column)}"
                 for name, t in fields]
        return f"named_struct({', '.join(parts)})"
    # array of structs
    element = source_node[1] if isinstance(source_node, tuple) else None
    var = "x" if depth == 0 else f"x{depth}"
    parts = [f"'{name}', {_build_expr(f'{var}.{name}', t, _lookup(element, name), depth + 1, column)}"
             for name, t in fields]
    return f"transform({path}, {var} -> named_struct({', '.join(parts)}))"


def bronze_expressions(schema):
    """[(column, Spark SQL expression)] for the given df.schema.

    `schema` may be a Spark StructType or a plain dict of
    field -> type (dict = struct, ("array", element) = array).
    """
    source = _normalize(schema)
    exprs = []
    for name, target_type in BRONZE_TARGET:
        if name in UTM_KEYS:
            # Derived from the original page_location query at ingest,
            # before masking strips it; absent event_params -> NULL.
            expr = (sql_utm_expr(name) if _lookup(source, "event_params") is not None
                    else "cast(null as string)")
            exprs.append((name, expr))
        else:
            exprs.append((name, _build_expr(
                name, target_type, _lookup(source, name), column=name)))
    return exprs
