AptevaDB alpha.26 makes online backups safe to run beside live traffic.

`BackupWithOptions(ctx, dir, BackupOptions{MaxBytesPerSecond, Progress})`
works like `Backup`: it copies from a snapshot, so writers continue, and a
cancelled copy is removed. It also limits how fast the copy reads records
(key plus value bytes) and reports the bytes read about once per MiB. A
backup of a large database otherwise reads as fast as the disk allows and
slows the reads and writes it runs beside.

Backups, including `Backup`, now sync every new file and directory before
returning. Checkpoints already synced the copy's data file, but a crash
right after a backup could still lose the directory entries.

The file format remains 10.
