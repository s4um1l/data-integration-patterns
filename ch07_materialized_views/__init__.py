"""Chapter 07: Materialized Views — multiple read models from one event stream.

One event stream, many projections. Each projection subscribes to the same
events and builds its own denormalized, query-optimized table. Need a new
view? Replay historical events — no schema migration, no backfill script.
"""
