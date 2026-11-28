# Clio Architecture

Clio separates **stable, product-neutral primitives** from **application-specific storage and routing policy**.

## Event Tiers (L0–L3)

| Tier | Name | Storage | Edge / Cloud Cost | Alerting / Escalation |
|---|---|---|---|---|
| `L0` | Raw logs & traces | Local machine only (`LogFs`, SQLite, journald, optional VictoriaLogs) | Zero egress, zero cloud DB writes | Never pushed; queried on demand via `evidence_ref` |
| `L1` | Aggregated metrics | Local + bounded edge buckets (explicit low-cardinality allowlist) | Bounded periodic writes + scheduled rotation | Only threshold transitions emit `L2`/`L3` |
| `L2` | State transitions & audit | Local + compact cloud summary (`<= 4 KiB`) with `evidence_ref` | Transition-only, episode-deduplicated, rotated | Quiet by default (visible in dashboards/CLI) |
| `L3` | Critical faults | Local + durable alert router (`ai_first` or `human_direct`) | Reserved quota + episode cooldown | Escalates to AI triage or immediate human push |

## Extension Ports

- `LocalSink`: pluggable write/rotate/health backend (`LogFsStore`, custom SQLite, JSONL, etc.).
- `LogSource`: pluggable read backend (`LogFsSource`, `VictoriaLogsSource`, `JournaldSource`, `CommandSource` for arbitrary CLI/SSH/SQLite readers).
- `EventTransport`: pluggable outbound `event-v1` sender (HTTP webhook, Unix domain socket, Cloudflare Worker Service Binding).
- `EpisodeBudget`: in-memory/edge storm guard enforcing cooldown deduplication and per-window write ceilings.
- `D1Rotate`: stateless chunked SQLite/D1 deletion helper preventing timeout spikes during scheduled cleanup.

## AI Triage & Verdict Loop

An `L3` event with `triage_policy: "ai_first"` carries an `evidence_ref` so an automated triage agent can query full on-machine logs across fallback sources, diagnose or safely remediate within policy, and return a `verdict-v1` (`resolved_by_ai`, `suppress_noise`, `escalate_human`, or `needs_approval`). Alert routers should always enforce a fail-safe timer that escalates to human notification if the triage pipeline is unreachable or times out.
