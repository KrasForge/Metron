# 0004: Waves, Praxis, sensors and circuits

Status: accepted, 2026-12-22 (METRON-006, METRON-007B).

**A wave is a set of partitions that become current together.** It is built on a branch of its own, which is then
promoted. A backfill is a list of waves in `orchestrator.db`, written before the work begins. A failed wave leaves
the others alone, and `--resume` repeats only the failed ones. One wave is worked on between two rounds of the loop.

**High-water mark.** If the address of a source holds `{from}` and `{to}`, a run asks for the days from the newest
partition with rows (minus `lookback`) to today. A backfill asks for the days of its wave. The mark is the largest
value of the partition column; it stands in the receipt as `watermark`. A new definition reads everything again.

**A run that finds nothing new writes nothing.** Not even the rejected rows, if they are those of the run before.
Only `orchestrator.db` changes in a round of the loop: it notes when the source was asked.

## Praxis

`metron compile --target praxis` prints a `praxis.plan`: a process for each table, edges between them, and the
access they ask for. Processes of Praxis have no network, and Praxis keeps only small outputs. Therefore:

- `compile` fetches the sources and pins everything a build reads below `<root>/_praxis/<wave>/`.
- A process sees the lakehouse read-only and writes only below `_praxis/`. It cannot publish and has no signing key.
  It can write in the directories of other tables of the waves, so files are compared with receipts afterwards.
- The contract of a process asks for the check `metron-receipt`. It is not in Praxis: a host gets it, and the executor
  `metron`, from `metron.compiler.praxis` (`tests/orchestrator/praxis_host.py` is a complete host). A host without
  the check approves nothing.
- Metron publishes a wave when every process of it was approved, and only the receipts with the approved digests.

With `METRON_PRAXIS_URL`, `METRON_PRAXIS_TOKEN` and `METRON_PRAXIS_PROGRAM` the orchestrator sends its waves there.
Host and orchestrator have to see the lakehouse at the same path. The name of a submission is
`metron:<asset>:<sha256 of the cursor>:<asset>` for a sensor and `metron:<backfill>:<wave>:<attempt>:<asset>` for a
backfill. It is saved before it is sent, and the last event after each event. After a crash the same wave goes on; if
the crash was between sending and saving, the host answers the second request with the process it already has.

## Sensors

A sensor looks at an ETag, a listing or a message number, not at the data. All changes within `burst_seconds` after
the first are one run. The cursor stays pending until that run has ended. A source with a sensor and neither a
schedule nor a promise below it is asked only when the sensor says so.

## Circuits

A lost column, or one with the wrong type in every row (of ten or more), trips the circuit of a source. A breaking
change of a table trips the circuits of the tables that read it with an unchanged query. Everything below stops;
published tables stay. `metron circuit reset <asset> --reason "..."` closes it. The event `metron.circuit.tripped` is
sent until a stream has taken it.

The approval of a circuit is local. Modulo's review inbox shows only approvals that its own workflows ask for; there is no way in
for another program.
