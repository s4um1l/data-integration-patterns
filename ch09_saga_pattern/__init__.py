"""Chapter 09: Saga Pattern — distributed transactions via choreography and orchestration.

An order spans multiple services: inventory, payment, driver assignment. If any
step fails after previous steps succeeded, we must compensate — undo the earlier
work. Sagas replace distributed 2PC with a sequence of local transactions and
compensating actions. Two flavors: choreography (decentralized, event-driven) and
orchestration (centralized coordinator with explicit state machine).
"""
