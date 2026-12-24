"""Site configuration. No site is hard-coded in pipeline logic."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class SiteConfig:
    site_id: str
    display_name: str
    source_type: str
    source_dataset: str
    timezone: str
    currency: str = "USD"
    ga4_property_id: str | None = None
    enabled: bool = True


# Seed row mirrored in setup SQL (ops.web_site_config). Pipeline code
# receives SiteConfig objects; adding a portal is a config row, not code.
SEED_SITES = [
    SiteConfig(
        site_id="google_merchandise_store",
        display_name="Google Merchandise Store",
        source_type="ga4_bigquery_export",
        source_dataset="bigquery-public-data.ga4_obfuscated_sample_ecommerce",
        timezone="America/Los_Angeles",
        currency="USD",
    )
]


def landing_path(landing_base: str, site_id: str, event_date: str) -> str:
    """Landing file path for one site/date, per architecture."""
    return f"{landing_base.rstrip('/')}/site_id={site_id}/event_date={event_date}/events.jsonl"
