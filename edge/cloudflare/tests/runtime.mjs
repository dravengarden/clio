import { readFileSync } from "node:fs";
import { createHash } from "node:crypto";
import { Bridge } from "../../../rust/target/edge/wasm.js";
export const module = new WebAssembly.Module(
  readFileSync(
    new URL("../../../rust/target/wasm32-unknown-unknown/release/vela_wasm.wasm", import.meta.url),
  ),
);
export const wasm = await Bridge.load(module);
export const hash = (data) => createHash("sha256").update(data).digest("hex");
export const query = { v: 1, operation: { op: "aggregate" }, range: { from_ms: 1, to_ms: 2 } };
