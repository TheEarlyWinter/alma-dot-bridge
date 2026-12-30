// Reserved MCP Events adapter interface — intentionally NOT implemented.
//
// Waking Dot from this bridge would require an official subscription
// capability (e.g. MCP Events / notifications that Dot itself exposes and
// authorizes). The allowed official docs (Alma hooks, OpenCode build/api,
// OpenCode server plugins) do not specify such a subscription for Dot, so
// v1 does not invent a webhook, does not call any cloud endpoint, and does
// not claim it can wake Dot. Dot polls/reads the local query surface
// (Alma plugin tools or the CLI) until an official Events capability exists.
//
// Future adapter contract (when Dot publishes one):
//   adapter.subscribe({ taskId, sessionId, onEnvelope }) -> { unsubscribe() }
//   - envelopes must match core/store.mjs schemaVersion 1
//   - registration/opt-in checks stay in Bridge.ingest()

export function createMcpEventsAdapter() {
  return {
    supported: false,
    reason:
      "MCP Events subscription not available/verified for Dot in the allowed official docs; " +
      "provide Dot's official subscription capability before enabling this adapter.",
    async subscribe() {
      throw new Error("mcp_events_not_supported: official Dot subscription capability required");
    },
  };
}
