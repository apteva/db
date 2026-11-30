AptevaDB alpha.25 publishes the read-path fixes from alpha.23 and alpha.24.
Those two tags are usable as Go modules, but their library still reported
version 0.2.0-alpha.22, so their release builds stopped at the version
check. This release reports the right version and changes nothing else.

Batch commits no longer block reads while they maintain indexes (alpha.24).
A commit used to read every replaced document and check unique indexes
under the database's exclusive lock, so on databases larger than memory
each commit stalled all reads for its disk reads. Commit now prepares that
work under the shared lock and applies it under the exclusive lock only if
nothing it depends on changed in between: no other write, no index
definition change, no index build and the batch unchanged. Otherwise it
recomputes it as before, so results and error order are unchanged.

Background memory trimming no longer holds the exclusive lock while it
measures residency (alpha.23). It now scans under a read snapshot and locks
only to remap chunks that stayed cold.

A one-branch $or is planned as its branch (alpha.23), so scoped aggregates
and counts keep their index prefix.

File format remains 10.
