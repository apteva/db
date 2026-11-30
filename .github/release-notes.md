AptevaDB alpha.24 stops batch commits from blocking reads while they
maintain indexes.

A batch commit used to compute its index maintenance under the database's
exclusive lock: for every record it read the document being replaced and
checked unique indexes. Every read takes that lock shared, so on databases
larger than memory each commit stalled all reads for its disk reads.
Commit now computes that work first under the shared lock and applies it
under the exclusive lock only if nothing it depends on changed in between:
no other write, no index definition change, no index build and the batch
unchanged. Otherwise the writer recomputes it as before, so results and
error order are unchanged. Batches that add computed values or feed
computed collections are unchanged.

File format remains 10.
