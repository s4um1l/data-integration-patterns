"""Exactly-once processing hardening patterns.

Demonstrates that exactly-once delivery is impossible (Two Generals Problem),
but exactly-once processing is achievable by combining idempotent producers
with transactional consumers that atomically commit offsets and side effects.
"""
