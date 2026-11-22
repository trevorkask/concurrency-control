# Concurrency Control

Concurrency control for the CMU 15-445 BusTub project. It lets transactions read a consistent snapshot of the database while other transactions insert, update, and delete rows.

Some key features that I implemented:

- Read and commit timestamps with watermark tracking
- Undo logs and tuple reconstruction for reading older row versions
- Table and index scans that respect transaction visibility
- Inserts, updates, and deletes with write-conflict detection
- Commit handling, rollback on abort, and garbage collection for old undo logs
- Primary-key checks, deleted-row reuse, and primary-key updates
- Serializable validation to detect conflicting reads and writes

All 35 transaction tests passed with UndefinedBehaviorSanitizer enabled. They cover snapshot visibility, rollback, garbage collection, primary-key changes, and concurrent transactions.
