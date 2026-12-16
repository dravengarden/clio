import module from "../../../rust/target/wasm32-unknown-unknown/release/vela_wasm.wasm";
import { worker } from "./handler.js";
export { VelaDoorbellDO } from "./doorbell.js";
export default worker(module);
