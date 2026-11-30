#!/usr/bin/env node
// Launcher for the `clio` CLI. The native binary ships in one optional,
// platform-specific package; npm installs only the one matching os/cpu.
"use strict";

const { spawn } = require("node:child_process");
const path = require("node:path");

const PLATFORM_PACKAGES = new Map([
  ["linux-x64", "@dravengarden/clio-linux-x64-musl"],
  ["linux-arm64", "@dravengarden/clio-linux-arm64-musl"],
  ["darwin-arm64", "@dravengarden/clio-darwin-arm64"],
]);

const platformKey = `${process.platform}-${process.arch}`;
const packageName = PLATFORM_PACKAGES.get(platformKey);

function installHelp(reason) {
  const supported = [...PLATFORM_PACKAGES.keys()].join(", ");
  console.error(
    [
      `clio: ${reason}`,
      "",
      `Prebuilt clio binaries exist for: ${supported}.`,
      "If your platform is listed, reinstall without --omit=optional,",
      "--no-optional, or --ignore-optional so the matching",
      `${packageName ?? "@dravengarden/clio-<platform>"} package is installed.`,
      "",
      "Other ways to install clio:",
      "  uv tool install clio-cli          # PyPI wheel with the same binary",
      "  cargo install clio-cli --locked   # build from source (Rust 1.97+)",
      "  https://github.com/dravengarden/clio/releases",
    ].join("\n"),
  );
  process.exit(1);
}

if (packageName === undefined) {
  installHelp(`no prebuilt binary is published for ${platformKey}.`);
}

let nativeBinary;
try {
  const manifest = require.resolve(`${packageName}/package.json`);
  nativeBinary = path.join(path.dirname(manifest), "bin", "clio");
} catch {
  installHelp(`the platform package ${packageName} is not installed.`);
}

if (process.env.CLIO_NPM_PRINT_NATIVE_PATH === "1") {
  process.stdout.write(`${nativeBinary}\n`);
  process.exit(0);
}

const child = spawn(nativeBinary, process.argv.slice(2), { stdio: "inherit" });
const forwardedSignals = ["SIGHUP", "SIGINT", "SIGQUIT", "SIGTERM"];
const handlers = new Map();

for (const signal of forwardedSignals) {
  const handler = () => {
    if (!child.killed) {
      child.kill(signal);
    }
  };
  handlers.set(signal, handler);
  process.on(signal, handler);
}

function removeSignalHandlers() {
  for (const [signal, handler] of handlers) {
    process.off(signal, handler);
  }
}

child.on("error", (error) => {
  removeSignalHandlers();
  if (error.code === "ENOENT" || error.code === "EACCES") {
    installHelp(`cannot execute ${nativeBinary} (${error.code}).`);
  }
  console.error(`clio: failed to start ${nativeBinary}: ${error.message}`);
  process.exit(1);
});

child.on("exit", (code, signal) => {
  removeSignalHandlers();
  if (signal !== null) {
    process.kill(process.pid, signal);
    return;
  }
  process.exit(code === null ? 1 : code);
});
