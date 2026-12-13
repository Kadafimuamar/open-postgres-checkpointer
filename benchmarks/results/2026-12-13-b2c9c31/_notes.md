# Notes on this run

The `planner statistics` header line holds for every section except the sync savers. The
`SYNC W-graph` and `SYNC-CONC W-graph` lines were measured before 126327c: they time every
turn, from a database that was never analysed. A sync-saver figure from a run at 126327c or
later covers only the turns after the warm-up and `ANALYZE`, so do not compare it with these
lines.
