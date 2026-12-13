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

The directory defaults to the current directory. One execution reads a single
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
at most 512 paths, 64 suggestions, and cardinalities capped at 128. Only
service, level and event name can have top values, limited to five per path
with at most 32 distinct short values.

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
