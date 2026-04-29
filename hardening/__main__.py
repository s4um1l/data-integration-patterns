"""Run all five production hardening modules in sequence.

    uv run python -m hardening           # all five
    uv run python -m hardening.snapshots  # just one
"""

import asyncio


async def main() -> None:
    print()
    print("+" + "=" * 66 + "+")
    print("|  Production Hardening: Five Things the Textbook Skips          |")
    print("+" + "=" * 66 + "+")
    print("""
  The chapters teach the patterns. These modules teach what breaks
  in production — and how to fix it.

  1. Snapshots        — O(1) aggregate loading instead of O(n) replay
  2. Dead Letter Queue — quarantine poison messages, keep the pipeline running
  3. Schema Evolution  — evolve event schemas without breaking history
  4. Exactly-Once      — exactly-once processing, not just delivery
  5. Backpressure      — bounded queues, rate limiting, load shedding

  Running all five...
""")

    from hardening.snapshots.demo import main as snapshots_main
    await snapshots_main()

    from hardening.dead_letter_queue.demo import main as dlq_main
    await dlq_main()

    from hardening.schema_evolution.demo import main as schema_main
    await schema_main()

    from hardening.exactly_once.demo import main as eo_main
    await eo_main()

    from hardening.backpressure.demo import main as bp_main
    await bp_main()

    print()
    print("+" + "=" * 66 + "+")
    print("|  All five hardening modules complete.                          |")
    print("+" + "=" * 66 + "+")
    print()


asyncio.run(main())
