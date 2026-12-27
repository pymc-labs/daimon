// The one extension pi loads: each permitted tool becomes a dialog request to the harness,
// which runs the call through its own tool gate and answers with the result.
import { readFileSync } from "node:fs";

const CONTINUE = "Tool approval resolved; continue.";

export default function (pi) {
  // The harness ends this pipe once it has written the manifest and the system prompt, which pi
  // reads after its extensions.
  readFileSync(Number(process.env.DAIMON_BRIDGE_TOLD));
  const manifest = JSON.parse(readFileSync(process.env.DAIMON_BRIDGE_MANIFEST, "utf8"));
  for (const tool of manifest.tools) {
    pi.registerTool({
      name: tool.name,
      label: tool.name,
      description: tool.description,
      parameters: tool.parameters,
      // One call in flight at a time keeps approvals and crash recovery exact.
      executionMode: "sequential",
      async execute(toolCallId, params, signal, _onUpdate, ctx) {
        const request = JSON.stringify({ call_id: toolCallId, name: tool.name, arguments: params });
        const reply = await ctx.ui.input("daimon.tool", request, { signal });
        if (reply === undefined) {
          return { content: [{ type: "text", text: "Tool call interrupted" }], details: {}, isError: true };
        }
        const result = JSON.parse(reply);
        return { content: result.content, details: {}, isError: result.is_error };
      },
    });
  }
  pi.on("before_agent_start", (event) => {
    event.systemPromptOptions.sections.cwd = manifest.cwd;
  });
  pi.registerCommand(manifest.resume, {
    description: "Resume after a tool approval",
    handler: async () =>
      pi.sendMessage({ customType: "daimon-resume", content: CONTINUE, display: false }, { triggerTurn: true }),
  });
}
