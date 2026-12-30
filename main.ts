// Alma entry point. Alma compiles TypeScript entry points automatically
// (bundled plugin-creator skill, §3); implementation lives in plain ESM
// under core/ so the identical code paths are unit-testable with Node.
// Live load inside Alma is verified by Dot at acceptance, not here.
export { activate } from "./core/alma-plugin.mjs";
