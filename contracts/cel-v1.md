# Offline plans and cel-v1

Use the [PlanV1 schema](plan-v1.json) for JSON or an equivalent TOML
document. Run the checker for expression typing, binding references, byte
limits, histogram ordering, memory admission and window alignment.

```sh
clio capabilities --json
clio schema --dir logs --json
clio plan check --file plan.toml --json
clio plan explain --file plan.toml --json
clio plan run --dir logs --file plan.toml --json
```

The directory defaults to the current directory. By default a run reads a single
local log store without an owner lock. The document never supplies a filename
to read, executable code or a destination.

```toml
version = 1
profile = "cel-v1"
group_by = ["svc"]
max_groups = 32
evaluation_ms = 1800000000000

[fields]
svc = { attr = "service", type = "string" }
n = { attr = "attributes.n", type = "int", missing = "exclude" }

[windows]
current = { width_ms = 60000 }
previous = { width_ms = 60000, offset_ms = 60000 }

[reduce]
observations = { op = "count" }
positive = { op = "count_if", expr = "n > 0" }
distribution = { op = "histogram", expr = "n", bounds = [0, 10, 100] }

[post]
share = "observations > 0 ? double(positive) / double(observations) : 0.0"
```

## Bindings and expressions

A field name is an ASCII CEL identifier up to 64 bytes. Bind a structural
string (`service`, `level`, `event_name`, `trace_id`, `msg`), the effective
event time `ts_ms` (int), or a query attribute using `attributes.` followed by
its literal key, including any dots. Resource and scope keys follow the query
view. Only the original record's event name counts as structural metadata.
String and byte values are limited to 1024 bytes. Schema discovery returns
at most 512 paths, 64 semantic field suggestions, and cardinalities capped at
128. Only service, level and event name can have top values, limited to ten per
path with at most 128 distinct short values (legacy LogFs top-level `code` maps
to `event_name`, while v2 OTLP attributes never override structural event names).

The profile supports signed 64-bit decimal integers, doubles, booleans,
UTF-8 strings, UTF-8 bytes (`b'abc'`), timestamps and durations. Use single or
double quotes and literal UTF-8 or escaped quotes, backslashes, tabs, carriage
returns and newlines. Byte bindings use the UTF-8 encoding of stored strings.
Time bindings use signed integer nanoseconds and time results use decimal
nanosecond strings. Timestamp literals use UTC whole seconds such as
`timestamp('2026-01-01T00:00:00Z')`. Duration literals use one integer and
one unit from `ns`, `us`, `ms`, `s`, `m`, `h`, as in `duration('5m')`.

- Use standard CEL boolean operators, same-type comparisons, ternaries with
  same-type branches, numeric arithmetic, integer remainder, and timestamp
  and duration addition or subtraction where defined. Integer division
  truncates toward zero and emits `CEL_INTEGER_RATIO`. Convert both operands
  with `double` for a fractional result.
- String methods are `contains`, `startsWith`, `endsWith` and `size`.
  `size(x)` or `x.size()` counts Unicode code points for strings and octets
  for bytes. `bytes(s)` converts a string to bytes.
- `attributes['n']` reads the binding for the declared key. Use
  `'n' in attributes` to test presence before defaulting. Each attribute can
  have one binding. There are no comprehensions, dynamic keys, regexes,
  extension functions or clock access.
- Both `missing` and `invalid` default to `unknown`. Use `exclude` to omit
  that input or `default` with an explicit typed `default` value. A present
  null is invalid. Each result accounts for its own dependencies. Logical
  masking and conditional branches can make a missing operand irrelevant.
  Type drift and missing counts are reported for the union of requested
  windows before selection.

## Execution and results

Omitting windows selects all retained time. For each named window subtract
the offset from the supplied evaluation time and round down to a multiple
of its width. This is the exclusive end of the most recent completed window.
Output ranges show inclusive millisecond endpoints. Each window evaluates
the same reducers and scalar post expressions independently. Post expressions
can reference scalar reducers by name. Histograms have inclusive upper bounds
and one final unbounded bucket. First and last order by event time, then by
scalar value. Empty counts are zero. Other empty scalar reductions are null.

The group limit keeps the lexicographically smallest typed keys. All excess
keys share a separate result with a null key and `overflow: true`. The
32 MiB maximum applies to compute state. Input buffers and the underlying
store listing are separate. A plan can request a smaller budget through
`memory_bytes`. Expressions are limited to 4096 bytes, 32 nested levels,
128 instructions each and 1024 total. The file limit is 65536 bytes.

Each output reports population, quality, coverage, reasons and sources tried.
Check coverage before consuming a partial value. Exit codes are 0 for complete,
3 for degraded evidence, 1 for unavailable input and 2 for invalid plans.
CEL diagnostic spans are half-open byte offsets in the expression at `path`.
Run `cargo run --release -p clio-cli --example phase1` from the Rust workspace
for a synthetic v5 scan and warmed scalar benchmark.

## Compute limits

`plan check`, `plan explain`, `plan run`, `capabilities`, `schema` and
`replay` accept `--config clio.toml`. Replay requires it. The CLI
`--profile` option selects a fresh preset. Individual CLI limits apply
last. The CEL version remains `profile = "cel-v1"` in a plan or rule.

| Preset | Threads | CPU per thread | Read per second | Compute memory |
| --- | ---: | ---: | ---: | ---: |
| constrained (default) | 1 | 0.25 | 32 MiB | 32 MiB |
| standard | 2 | 0.5 | 128 MiB | 64 MiB |
| performance | available CPUs up to 64 | 1 | unlimited | 256 MiB |

```toml
[compute.limits]
profile = "standard"
max_threads = 2
max_cpu_ratio = 0.5
max_read_bytes_per_sec = "64 MiB"
max_memory_bytes = "48 MiB"
max_wall_ms = 30000
```

Use `--max-threads`, `--max-cpu-ratio`, `--max-read-bytes-per-sec`,
`--max-memory-bytes` and `--max-wall-ms` for overrides. Sizes accept
integer bytes or KiB, MiB and GiB. Read rate zero or `unlimited` disables
read pacing. A missing wall limit allows the job to run to completion.
An exhausted deadline yields partial coverage and `compute_budget_exceeded`.
The CPU ceiling applies to the combined thread budget. Pacing uses batches
and 64 KiB chunks. Reported `throttled_ms` sums worker sleep time.
The individual plan and live state budgets still apply. Extra memory
admits parallel workers, replay buffers and source snapshots. Scans merge
segments in store order. Sums and Track use bounded batches to preserve
the exact serial fold order. The CLI reports the active ceilings even if
fewer segments or insufficient workspace limit parallelism.

## Correlation and comparisons

`track` accepts a declared string `key`, a positive `ttl_ms` up to seven
days, `max_keys` from 1 to 4096 and boolean CEL predicates. The same
object works in RuleV1. Track reserves the integer reducer variable
`elapsed_ms`. It runs after selection and before grouping. Matches consume
the current event. Repeated starts leave the original deadline unchanged.
Deadlines are exclusive. At an equal timestamp, expirations run first,
then inputs in scan or admission order. Regressing event time degrades
coverage. Excess keys are rejected and reported as lost evidence.

| Pattern | Behavior |
| --- | --- |
| consecutive | Emit after `count` consecutive true `start` predicates for that key. A false predicate resets its run. |
| sequence | Emit on the first `end` after `start` within TTL. Reduce the ending row with the elapsed time. |
| without | Emit the saved start fields at the deadline unless an `end` intervenes. Set `duration_ms` within TTL. Offline plans must provide `evaluation_ms` to advance time. |

A plan can use up to eight named `populations` instead of windows. Each
value is a boolean CEL expression. The same group and reducers apply to
each cohort. For two or more cohorts or windows with at most 32 total
columns, post expressions can name aligned results as `name_reducer`.
For example, `recent_n - prior_n` compares counts for the same key.
Each result reports the comparison. Joint validity counts an observation
once per referenced population, including when several reducers use it.
See the [examples](plan-v1.json) for complete plans.

Use `clio plan run --file plan.json --sources sources.json --from 1h --mode fanout`
to run over bounded source snapshots (`--from` and `--to` accept epoch
milliseconds, RFC 3339 timestamps, or relative durations such as `30m` and `1h`,
and also prune local `--dir` segments). The alternative `--mode fallback`
uses priority order. Fan-out shares the row and byte budget across sources.
Input truncation, missing sources, unverifiable inputs and missing structural
event names are reported. Source rows are processed in stable timestamp
order. Local scans verify the full compressed tag even on catalog hits.
Old or invalid catalogs fall back to payload decoding.

Run the release benchmark from the Rust workspace on Linux with
`cargo test --release -p clio-cli --test compute phase3_benchmark -- --ignored --nocapture`.
