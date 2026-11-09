# Query Execution

Query execution for the CMU 15-445 BusTub project. It takes SQL query plans and runs them, from scanning tables and updating rows to joining, sorting, and grouping results.

Some key features that I implemented:

- Table scans, inserts, updates, and deletes that keep indexes in sync
- Index scans with composite keys and partial lookups
- Aggregation, nested loop joins, and index joins
- Partitioned hash joins and optimizer rules for choosing indexes and hash joins
- External merge sorting with temporary pages, NULL ordering, and limits
- Window functions with partitions, running aggregates, and ranks

All 44 tests in the regression run passed with UndefinedBehaviorSanitizer enabled. They cover the SQL queries and edge cases like empty inputs, NULL values, repeated execution, and temporary-page cleanup.
