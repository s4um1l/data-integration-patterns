"""Chapter 08: Idempotent Consumers — safely handling duplicate event delivery.

At-least-once delivery means duplicates are guaranteed over time. Idempotent
consumers ensure that processing the same event twice produces the same result
as processing it once. Three strategies: dedup table, version tracking, and
natural idempotency.
"""
