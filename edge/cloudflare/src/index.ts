import module from "../../../rust/target/wasm32-unknown-unknown/release/clio_wasm.wasm";
import { worker } from "./handler.js";
export { ClioDoorbellDO } from "./doorbell.js";
export default worker(module);
