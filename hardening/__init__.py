"""Production Hardening — five things the textbook skips.

The chapters teach the patterns. These modules teach what breaks in production:

- snapshots: O(1) aggregate loading instead of O(n) replay
- dead_letter_queue: quarantine poison messages, keep the pipeline running
- schema_evolution: evolve event schemas without breaking history
- exactly_once: exactly-once processing via idempotent producers + transactional consumers
- backpressure: bounded queues, rate limiting, load shedding
"""
