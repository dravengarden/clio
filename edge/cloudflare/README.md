# Vela WASM bridge for Workers

This directory holds the TypeScript bridge (`src/wasm.ts`) to the
`vela-wasm` module. The bridge validates and hashes queries and merges
partial results with the same Rust code that the native binary uses.

Run `nix develop -c just check-edge` from the repository root. This builds
the release WASM module, typechecks and compiles the bridge, then runs Node 22
parity tests against that binary. No npm install is required.

There is no deployable Worker here. The earlier edge Relay, Doorbell, D1
summary Hub, usage guard, artifact store and HTTPS fan-out to leaf targets
were removed. A Cloudflare-native event Hub is being rebuilt from scratch. It
handles alerts, host liveness and an authenticated query gateway that reads
through each host. Raw logs, traces and metrics stay on the hosts. The Hub
Worker and its Wrangler configuration will arrive in a later change.
