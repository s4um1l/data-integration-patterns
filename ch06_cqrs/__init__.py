"""Chapter 06: CQRS — Command Query Responsibility Segregation.

Split the write model (event store) from the read model (materialized views).
Writes append events; reads query denormalized projections. The two sides
communicate through an event bus, introducing eventual consistency but
unlocking fast, flexible queries without replaying event streams.
"""
