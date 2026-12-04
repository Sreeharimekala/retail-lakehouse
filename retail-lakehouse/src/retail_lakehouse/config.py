"""Central configuration for the Retail Lakehouse.

Everything that differs between environments (Free Edition vs. a company
workspace, dev vs. prod) is resolved here so notebooks never hard-code names.

Unity Catalog layout (three-level names: catalog.schema.table):

    <catalog>.bronze.<entity>_raw        raw, append-only, ingestion metadata
    <catalog>.silver.<entity>            cleaned, validated, latest version per key
    <catalog>.gold.dim_* / fact_* / *_summary / v_*
    <catalog>.ops.*                      audit, rejected rows, watermarks

Raw files land in a Unity Catalog volume:

    /Volumes/<catalog>/ops/raw/<entity>/batch_id=<B001>/<file>
"""
from __future__ import annotations

import os
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone

ENTITIES = ["customers", "products", "orders", "order_items", "payments", "inventory"]

# Source file format per entity: mixed on purpose so you practise both readers.
SOURCE_FORMAT = {
    "customers": "csv",
    "products": "csv",
    "inventory": "csv",
    "orders": "json",
    "order_items": "json",
    "payments": "json",
}

# Business key per entity (what MERGE matches on in Silver).
BUSINESS_KEYS = {
    "customers": ["customer_id"],
    "products": ["product_id"],
    "orders": ["order_id"],
    "order_items": ["order_item_id"],
    "payments": ["payment_id"],
    "inventory": ["snapshot_date", "product_id", "warehouse_id"],
}


@dataclass
class LakehouseConfig:
    catalog: str = "workspace"          # Free Edition default catalog
    bronze: str = "bronze"
    silver: str = "silver"
    gold: str = "gold"
    ops: str = "ops"
    raw_volume: str = "raw"             # lives in the ops schema
    batch_id: str = "B001"
    run_id: str = field(default_factory=lambda: uuid.uuid4().hex[:12])
    run_started_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))

    # ---- fully-qualified helpers -------------------------------------------------
    def schema(self, layer: str) -> str:
        return f"{self.catalog}.{getattr(self, layer)}"

    def table(self, layer: str, name: str) -> str:
        return f"{self.schema(layer)}.{name}"

    def bronze_table(self, entity: str) -> str:
        return self.table("bronze", f"{entity}_raw")

    def silver_table(self, entity: str) -> str:
        return self.table("silver", entity)

    def rejected_table(self, entity: str) -> str:
        return self.table("ops", f"rejected_{entity}")

    @property
    def volume_root(self) -> str:
        return f"/Volumes/{self.catalog}/{self.ops}/{self.raw_volume}"

    def raw_path(self, entity: str, batch_id: str | None = None) -> str:
        base = f"{self.volume_root}/{entity}"
        return f"{base}/batch_id={batch_id}" if batch_id else base

    def checkpoint_path(self, entity: str) -> str:
        return f"{self.volume_root}/_checkpoints/{entity}"

    def schema_path(self, entity: str) -> str:
        return f"{self.volume_root}/_schemas/{entity}"


def load_config(batch_id: str | None = None, catalog: str | None = None) -> LakehouseConfig:
    """Build config from (in priority order) explicit args, env vars, defaults.

    In a Lakeflow Job the notebook receives `batch_id` / `catalog` as task
    parameters (widgets); locally you can export RL_BATCH_ID / RL_CATALOG.
    """
    return LakehouseConfig(
        catalog=catalog or os.environ.get("RL_CATALOG", "workspace"),
        batch_id=batch_id or os.environ.get("RL_BATCH_ID", "B001"),
    )
