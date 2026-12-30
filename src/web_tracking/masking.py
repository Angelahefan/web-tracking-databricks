"""Data masking applied at Bronze ingest (landing -> Bronze).

Bronze never stores the original identifiers, so Silver, sessions
and Gold inherit masked values with no further work:

- ``user_pseudo_id`` / ``user_id``: salted SHA-256 hex digest,
  ``sha256(salt + ":" + id)``. Deterministic, so sessionisation and
  distinct-user counts still work; the raw ID cannot be read back
  from Silver. This is pseudonymisation, not anonymisation.
- ``page_location``: utm_source/medium/campaign are extracted into
  Bronze columns first, then query string and fragment are stripped
  (they can carry emails, tokens, search terms).
- ``geo``: region/city nulled at ingest; Silver keeps country only.

The salt comes from the ``WEB_TRACKING_MASK_SALT`` environment
variable (Databricks secret / job environment in a real deployment).
The dev default below is only acceptable for the public sample data:
anyone who knows the salt and a raw ID can recompute its hash.
Rotating the salt changes every hash, so a rotation requires
re-ingesting from landing/source for the full retained window;
Bronze alone cannot be re-masked (the raw ID is gone). The S3
landing files still contain the original values and must stay
access-restricted with short retention.
"""

from __future__ import annotations

import copy
import hashlib
import os
import re
from urllib.parse import parse_qs, urlsplit

UTM_KEYS = ("utm_source", "utm_medium", "utm_campaign")

# Governance registry mirror: (field, sensitivity, masking_method).
# Seeded into ops.data_classification by setup/setup_unity_catalog.sql;
# a unit test keeps the two in sync. Registry only -- the masking
# functions below are the enforcement.
DATA_CLASSIFICATION = (
    ("user_pseudo_id", "high", "salted_sha256"),
    ("user_id", "high", "salted_sha256"),
    ("event_params.page_location", "medium", "strip_query_and_fragment"),
    ("geo.region", "medium", "null"),
    ("geo.city", "medium", "null"),
    ("geo.country", "low", "keep"),
    ("utm_source", "low", "keep"),
    ("utm_medium", "low", "keep"),
    ("utm_campaign", "low", "keep"),
)

DEV_DEFAULT_SALT = "dev-only-web-tracking-salt-change-me"
SALT_ENV_VAR = "WEB_TRACKING_MASK_SALT"


def mask_salt() -> str:
    return os.environ.get(SALT_ENV_VAR) or DEV_DEFAULT_SALT


def hash_identifier(value, salt: str | None = None):
    """Salted SHA-256 of an identifier; None/empty stays None."""
    if not value:
        return None
    digest = hashlib.sha256(f"{salt or mask_salt()}:{value}".encode())
    return digest.hexdigest()


def extract_utm(url) -> dict:
    """utm_source/medium/campaign from a page URL query; None if absent."""
    result = {key: None for key in UTM_KEYS}
    if not url:
        return result
    query = parse_qs(urlsplit(url).query)
    for key in UTM_KEYS:
        values = query.get(key)
        if values and values[0]:
            result[key] = values[0]
    return result


def strip_url_query(url):
    """Drop the query string and fragment from a page URL."""
    if not url:
        return url
    return re.split(r"[?#]", url, maxsplit=1)[0]


def sql_hash_expr(column: str, salt: str | None = None) -> str:
    """Spark SQL equivalent of hash_identifier for a column."""
    escaped = (salt or mask_salt()).replace("'", "''")
    return (f"CASE WHEN nullif({column}, '') IS NULL THEN NULL "
            f"ELSE sha2(concat('{escaped}', ':', {column}), 256) END")


def sql_strip_url_query(expr: str) -> str:
    """Spark SQL equivalent of strip_url_query for an expression."""
    return f"split_part(split_part({expr}, '?', 1), '#', 1)"


def sql_utm_expr(key: str) -> str:
    """Spark SQL: utm value from the page_location event_param.

    Must run on the original URL, before sql_strip_url_query.
    """
    return (f"get(transform(filter(event_params, p -> p.key = 'page_location'), "
            f"p -> nullif(try_parse_url(p.value.string_value, 'QUERY', '{key}'), '')), 0)")


def mask_event(event: dict, salt: str | None = None) -> dict:
    """Masked copy of one landed event, as stored in Bronze."""
    row = copy.deepcopy(event)
    row["user_pseudo_id"] = hash_identifier(row.get("user_pseudo_id"), salt)
    row["user_id"] = hash_identifier(row.get("user_id"), salt)
    for key in UTM_KEYS:
        row.setdefault(key, None)
    for param in row.get("event_params") or []:
        if param.get("key") == "page_location":
            value = param.get("value") or {}
            if value.get("string_value"):
                # Extract UTM before stripping the query string.
                row.update(extract_utm(value["string_value"]))
                value["string_value"] = strip_url_query(value["string_value"])
    geo = row.get("geo")
    if isinstance(geo, dict):
        geo["region"] = None
        geo["city"] = None
    return row
