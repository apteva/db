AptevaDB alpha.27 reduces the time checkpoint relocation can block reads.
The checkpointer limits how many page slots it inspects per writer-lock hold
and resumes unfinished tail scans at the next checkpoint. It trims the cache
in batches after checkpointed pages become clean. Relocation also skips
retired pages that older snapshots may still hold.

The file format remains 10. Existing databases and backups need no migration.
