"""Chapter 10: Stream Processing — transform event streams in flight, not at rest.

You need real-time analytics: orders per restaurant in the last 5 minutes, running
average order value, revenue trends. These are streaming questions. You don't query
a database — you process events as they flow through windows, joins, and aggregations.
This is what Kafka Streams and Flink do, simplified in pure Python with asyncio.
"""
