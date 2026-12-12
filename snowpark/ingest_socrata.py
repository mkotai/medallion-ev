"""Snowpark stored procedure: ingest Socrata JSON exports from a stage into Bronze.

Deployed by sql/01_bronze.sql as EV_DEMO.BRONZE.SP_INGEST_SOCRATA(VARCHAR).
This file is the source of truth (lint + local tests); the DDL inlines it.

Why parse at ingestion (not in a Silver UDTF):
- A Python UDTF joined via LATERAL forces FULL refresh on the Silver Dynamic
  Table. Landing one row per record in Bronze lets Silver be plain SQL and
  refresh INCREMENTAL: a new monthly file only processes its own rows.
- Reading the staged file with SnowflakeFile removes the 16 MB VARIANT limit
  of loading the whole document into one Bronze row.
- Bronze stays raw: values are kept as delivered (strings); the only change is
  mapping positional arrays to names from meta.view.columns[].fieldName.

Idempotency: a file is skipped when (file_name, stage_md5) is already in
BRONZE.EV_SOURCE_FILES. The file row is written last, so a failed run leaves
only orphan record rows, which are purged at the start of the next run and are
invisible to Silver (inner join on load_id).
"""

import hashlib
import json
import re
import uuid
from datetime import UTC, datetime

# Socrata system columns (":sid", ":id", ...) and computed georegions
# (":@computed_region_*") are prefixed with ":" and are not business data.
SYSTEM_PREFIX = ":"
SNAPSHOT_PATTERN = re.compile(r"as of\s+([A-Za-z]+\s+\d{1,2},\s+\d{4})", re.IGNORECASE)

STAGE = "@EV_DEMO.RAW.EV_LANDING"
FILES_TABLE = "EV_DEMO.BRONZE.EV_SOURCE_FILES"
ROWS_TABLE = "EV_DEMO.BRONZE.EV_SOURCE_ROWS"
BATCH_SIZE = 50_000


def _epoch_to_ntz(value):
    if value is None:
        return None
    return datetime.fromtimestamp(int(value), tz=UTC).replace(tzinfo=None)


def parse_file_meta(doc):
    """File-level attributes: schema fingerprint, snapshot and publication dates."""
    view = doc["meta"]["view"]
    columns = view["columns"]
    business_cols = [
        (pos, c["fieldName"], c.get("dataTypeName"))
        for pos, c in enumerate(columns)
        if not c["fieldName"].startswith(SYSTEM_PREFIX)
    ]
    schema_hash = hashlib.md5(
        json.dumps([(n, t) for _, n, t in business_cols]).encode()
    ).hexdigest()

    # Snapshot reference date lives only in free text, e.g.
    # "Data includes ... registered as of January 31, 2023."
    # Fallback: date the rows were published (rowsUpdatedAt).
    published_at = _epoch_to_ntz(view.get("rowsUpdatedAt"))
    period_text = (
        view.get("metadata", {})
        .get("custom_fields", {})
        .get("Temporal", {})
        .get("Period of Time", "")
    )
    snapshot_date, snapshot_source = None, None
    match = SNAPSHOT_PATTERN.search(period_text or "")
    if match:
        try:
            snapshot_date = datetime.strptime(
                re.sub(r"\s+", " ", match.group(1)), "%B %d, %Y"
            ).date()
            snapshot_source = "META_PERIOD_OF_TIME"
        except ValueError:
            snapshot_date = None
    if snapshot_date is None and published_at is not None:
        snapshot_date = published_at.date()
        snapshot_source = "FALLBACK_ROWS_UPDATED"

    return {
        "business_cols": business_cols,
        "sid_pos": next(
            (i for i, c in enumerate(columns) if c["fieldName"] == ":sid"), None
        ),
        "schema_hash": schema_hash,
        "snapshot_date": snapshot_date,
        "snapshot_date_source": snapshot_source,
        "source_rows_updated_at": published_at,
        "file_rows": len(doc.get("data") or []),
        "columns_meta": [
            {
                "position": pos,
                "fieldName": c["fieldName"],
                "name": c.get("name"),
                "dataTypeName": c.get("dataTypeName"),
                "description": c.get("description"),
            }
            for pos, c in enumerate(columns)
        ],
        "dataset": {
            "id": view.get("id"),
            "name": view.get("name"),
            "attribution": view.get("attribution"),
            "custom_fields": view.get("metadata", {}).get("custom_fields"),
        },
    }


def iter_records(doc, file_meta):
    """Yield (row_num, socrata_row_id, record) with values kept as delivered."""
    business_cols = file_meta["business_cols"]
    sid_pos = file_meta["sid_pos"]
    for row_num, row in enumerate(doc.get("data") or [], start=1):
        record = {name: row[pos] for pos, name, _ in business_cols if pos < len(row)}
        socrata_row_id = row[sid_pos] if sid_pos is not None else None
        yield row_num, socrata_row_id, record


def _list_files(session, prefix):
    listed = session.sql(f"LIST {STAGE}/{prefix}").collect()
    files = []
    for f in listed:
        # LIST returns "<stage_name>/<relative_path>"
        relative = f["name"].split("/", 1)[1]
        if relative.lower().endswith(".json"):
            files.append((relative, f["md5"], f["size"]))
    return sorted(files)


def _already_loaded(session):
    rows = session.sql(f"SELECT file_name, stage_md5 FROM {FILES_TABLE}").collect()
    return {(r["FILE_NAME"], r["STAGE_MD5"]) for r in rows}


def main(session, prefix):
    from snowflake.snowpark.files import SnowflakeFile
    from snowflake.snowpark.functions import col, parse_json, to_object
    from snowflake.snowpark.types import (
        LongType,
        StringType,
        StructField,
        StructType,
    )

    # Purge rows of runs that failed before writing their file row.
    session.sql(
        f"DELETE FROM {ROWS_TABLE} WHERE load_id NOT IN "
        f"(SELECT load_id FROM {FILES_TABLE})"
    ).collect()

    loaded = _already_loaded(session)
    row_schema = StructType(
        [
            StructField("LOAD_ID", StringType()),
            StructField("ROW_NUM", LongType()),
            StructField("SOCRATA_ROW_ID", StringType()),
            StructField("RECORD_JSON", StringType()),
        ]
    )
    summary = {"prefix": prefix, "loaded": [], "skipped": []}

    for relative, stage_md5, size in _list_files(session, prefix):
        if (relative, stage_md5) in loaded:
            summary["skipped"].append(relative)
            continue

        with SnowflakeFile.open(
            f"{STAGE}/{relative}", "rb", require_scoped_url=False
        ) as fh:
            raw = fh.read()
        doc = json.loads(raw)
        meta = parse_file_meta(doc)
        load_id = str(uuid.uuid4())

        # Owner's-rights procedures cannot create temporary tables: append each
        # batch straight into Bronze, converting the JSON string to OBJECT.
        def write_batch(rows):
            session.create_dataframe(rows, row_schema).select(
                col("LOAD_ID"),
                col("ROW_NUM"),
                col("SOCRATA_ROW_ID"),
                to_object(parse_json(col("RECORD_JSON"))).alias("RECORD"),
            ).write.save_as_table(ROWS_TABLE, mode="append", column_order="name")

        batch, written = [], 0
        for row_num, sid, record in iter_records(doc, meta):
            batch.append((load_id, row_num, sid, json.dumps(record)))
            if len(batch) >= BATCH_SIZE:
                write_batch(batch)
                written, batch = written + len(batch), []
        if batch:
            write_batch(batch)
            written += len(batch)

        # File row last = commit marker for this load.
        session.sql(
            f"""
            INSERT INTO {FILES_TABLE} (
              load_id, file_name, stage_md5, content_md5, file_size, file_rows,
              source_rows_updated_at, snapshot_date, snapshot_date_source,
              schema_hash, columns_meta, dataset_meta)
            SELECT ?, ?, ?, ?, ?, ?, ?::TIMESTAMP_NTZ, ?::DATE, ?, ?,
                   PARSE_JSON(?), PARSE_JSON(?)
            """,
            params=[
                load_id,
                relative,
                stage_md5,
                hashlib.md5(raw).hexdigest(),
                size,
                meta["file_rows"],
                meta["source_rows_updated_at"].isoformat()
                if meta["source_rows_updated_at"]
                else None,
                meta["snapshot_date"].isoformat() if meta["snapshot_date"] else None,
                meta["snapshot_date_source"],
                meta["schema_hash"],
                json.dumps(meta["columns_meta"]),
                json.dumps(meta["dataset"]),
            ],
        ).collect()

        summary["loaded"].append(
            {
                "file": relative,
                "load_id": load_id,
                "rows": written,
                "snapshot_date": str(meta["snapshot_date"]),
            }
        )

    return summary
