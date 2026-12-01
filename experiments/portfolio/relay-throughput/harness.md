# J9a harness

The harness implements the original [registration](protocol.md). The
accepted J2 run is 46167877628, attempt 1. J2's repository tools are pinned
to `df1bc3117d0d903a69b4a052aa61f95f30a3ffa8`. The historical bridge uses
the rebuilt J2 runtime, worker, exporter, and checker pins. The candidate
uses a single runtime OCI layout built in qualification and restored by
digest in each pair. Both candidate arms use the same worker, J2 sender,
resource settings, and timing switch.

The seed is generated from the accepted job-1 grid A archive. Replay
binds the archive hash and the canonical ordered manifest hash
`4bc691961defc24b24eb11a90353b3fb15184f751891352253e6e3f136148cce`.
The builder selects the lowest 600 reconciled workflow IDs, requires six
originally published outbox rows for each, and keeps their IDs, payloads,
types, topics, revisions, and database creation times. Restore uses an
empty migrated database with the original workflow and definition
parents. Fresh topic identities and offsets, initial claimable rows, the
fsynced DB-clock marker and release bracket, raw stage observations,
durable final rows, and all broker offsets support the rate replay.

Qualification runs both diagnostic arms with a five-second CPU profile
and two goroutine snapshots through the private pprof handler. It exercises
the no-arrivals, short-claim, failing-broker, claim-error,
finalization-error, cancellation, and drain controls. The registered
workflow run reuses J2's precommitted sender, checked expiry, and quiet
drain replay. It retains running relay scrape cuts, the independently
recomputed checker receipt, and workflow spans. Rated pairs have active
profiling disabled. SQL plans are
conditional on stage evidence identifying a SQL hotspot. There is no
tuning candidate in the initial campaign.

For the R480 amendment, `j2-hosted-tools.json` records the reviewed J9a
Python harness files used for live observation, sender supervision and
stop evidence. The J2 checkout supplies their other dependencies, the
pinned sender build, the historical images and the replay tools. The live
sender runs under an observer-side supervisor. Closing its exec stdin
requests termination. The harness allows eight seconds for that stream to
exit, then kills the local client if needed and continues journal capture
and episode teardown. Closeout attempts the journal, pods/events and
database probes independently. A retained `stop.json` includes the original
summary fields plus structured errors with their source, thread and command
sequence where applicable. See the [runner I/O rule](protocol.md#r480-runner-io-amendment-for-the-next-campaign).

The seeded sampler retains `seed-<index>/runner-io-samples.jsonl` in both
modes. It reads only `/proc/pressure/io` and the aggregate `/proc/stat` CPU
line before launching the armed seeded command, every 15 seconds while it
runs, and again at checked return. The samples bracket the DB-measured
window. The scored timestamps and the existing seeded DB and Kafka
instrumentation stay as registered. A crossing stops the local exec and
retains its available output. The harness tries to read the activation
file and requests termination of the relay pod, with a five-second client
timeout for each, before entering the regular stop and teardown path.

## Offline verification

```sh
GOMAXPROCS=2 go run -p 1 ./cmd/j9a-harness dry-run
GOMAXPROCS=2 go test -p 1 ./internal/j9aharness ./cmd/j9a-harness
```

Open each reviewed ZIP with `python scripts/j9a_packet.py unpack ZIP DIR`.
The unpacker checks the sealed equality record and restores every logical
file before replay. Large JSON files use lossless ZIP LZMA compression.
Replay measurement using the pinned J2 source and the external SHA-256 of
each evidence index. Each path below is the packet's inner `evidence`
directory.

```sh
python scripts/j9a_replay.py --binary ./j9a-harness --j2-source ./j9a-j2-source \
  --pair pair-1/evidence "$INDEX_1" --pair pair-2/evidence "$INDEX_2" \
  --pair pair-3/evidence "$INDEX_3" --bridge bridge/evidence "$BRIDGE_INDEX"
```

The forecast is 125/150 minutes for qualification, 195/210 per pair, and
110/120 for the bridge. The initial total is 820 forecast runner minutes
under a 900-minute cap. Optional tuning confirmation adds up to three
195/210-minute pairs and requires a separately reviewed candidate. Each
packet is bounded at 500 MiB compressed. Packet overflow preserves the
bounded evidence already collected and records invalidity.

## Hosted qualification

After Claude reviews the exact candidate and the workflow is available
on the repository's default branch, dispatch qualification with that
candidate's reviewed ref and full commit SHA.

```sh
GOMAXPROCS=2 go run -p 1 ./cmd/j9a-harness dry-run
gh workflow run j9a.yml --ref "$REVIEWED_REF" \
  -f mode=qualification -f campaign="$CAMPAIGN" -f reviewed_head="$REVIEWED_HEAD"
```

Use an unused campaign ID beginning with `j9a-`. The qualification
workflow uploads `j9a-qualification-<run>-0`. Review its replay verdict
and the accompanying `j9a.qualification.json` receipt. To verify the receipt
against the ZIP while unpacking, pass `--qualification-receipt j9a.qualification.json`.
The receipt records raw and compressed bytes and projects a two-arm
packet by adding a full workflow arm and ZIP overhead. Measurement
requires that projection to fit within 400 MiB (80% of the job cap).
Measurement subsequently takes the
same head and campaign, that successful attempt-1 run ID, and the
reviewed SHA-256 of `j9a.qualification.json`. A candidate change requires
fresh qualification.
