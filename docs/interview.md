# Interview scenarios

- Bronze vs Silver vs Gold: raw event preservation, validated current state, business aggregates.
- Delta versus Parquet: Delta adds transaction log, ACID table commits, schema enforcement and version history on top of data files.
- MERGE and late updates: match order ID and only update for greater source sequence. An event ID is immutable. Ties must be resolved upstream.
- Idempotency: insert-only Bronze MERGE, sequence-guarded Silver MERGE and deterministic Gold rebuild. No cross-table atomicity; retry repairs incomplete outputs.
- Why not a global watermark? A late change can arrive with an older timestamp. Use a source change sequence, event-level identity or bounded lookback with reconciliation.
- Time travel: inspect DeltaTable.history() and read using option('versionAsOf', version); retention and VACUUM limit historical access.
- Optimization: discuss file sizes, partition pruning and compaction; measure before choosing a strategy. No performance benchmark claimed.
- Databricks deployment: use a compatible runtime with built-in Delta, omit local Spark builder, pass an existing spark session and adapt paths to authorized Unity Catalog volumes or tables. This local code does not create cloud resources.
- Limitations: one writer, full Bronze rescan and Gold overwrite, no delete events, ambiguous sequences stop processing and require remediation, no production SLA.
