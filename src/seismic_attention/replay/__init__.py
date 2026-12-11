"""Replay of a stretch of 2024-2025 on a simulated clock (docs/replay.md).

controller  releases posts, earthquakes and labels as files for NiFi (pure Python)
models      placeholder batch and online models, metrics, test-then-train (pure Python)
registry    versioned models handed from the batch layer to the speed layer (pure Python)
serving     where predictions go: HDFS now, Cassandra later
speed       the speed layer: features + predictions from the Kafka lines (Spark)
"""
