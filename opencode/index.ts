// OpenCode server-plugin entry (build/plugins/server):
//   export default Plugin.define({ id, async setup(ctx) { ... } })
// setup returns a cleanup function. Install the whole repo tree as the
// plugin package so the relative core/ import resolves; see README
// "Isolated install". Live load is verified by Dot at acceptance.
import { Plugin } from "@opencode/plugin";
import { setupOpenCodeBridge } from "../core/opencode-plugin.mjs";

export default Plugin.define({
  id: "alma-dot-bridge",
  async setup(ctx: any) {
    return setupOpenCodeBridge(ctx, ctx.options ?? {});
  },
});
