import { expect, test, type Page, type WebSocketRoute } from "@playwright/test";
import { PROTOCOL_VERSION } from "../src/protocol";

const SID = "handoff-thread";
const GENERATION = "handoff-test-wrapper";
type Command = Record<string, unknown>;

/** Run the real App and RelayWs against an in-browser stub, never a model. */
async function mockControlSurface(page: Page) {
  let socket: WebSocketRoute;
  let owner: "desktop" | "remote" = "desktop";
  let revision = 1;
  let seq = 0;
  let historyBuildSeq = 0;
  const commands: Command[] = [];
  const restores: Command[] = [];
  const historyTurns: Command[] = [];
  const send = (event: Command) => socket.send(JSON.stringify({
    v: PROTOCOL_VERSION, ts: 1, ...event,
  }));
  const ack = (command: Command) => send({
    type: "command_ack", cmd_id: command.cmd_id, client_id: command.client_id,
  });
  const surface = () => send({
    type: "codex_control_surface_state", active: owner, state: owner, revision,
  });
  function completeRestore(command: Command, acknowledge = true, cold = false) {
    if (cold) {
      seq = 0;
      send({ type: "replay_start", sid: SID, from_seq: 0, to_seq: 0,
        truncated: false, rebuild: true, generation: GENERATION });
      send({ type: "replay_end", sid: SID, to_seq: 0, truncated: false });
    }
    send({ type: "snapshot", sid: SID, cc_session_id: SID, state: "idle",
      generation: GENERATION, tail_text: "", cwd: "/tmp/test-project" });
    send({ type: "session_focus", sid: SID, session_id: SID, cwd: "/tmp/test-project" });
    send({ type: "session_control", sid: SID, generation: GENERATION,
      control_mode: "codex_shared", write_state: "writable",
      terminal_attached: false, revision });
    for (const event of [
      { type: "model", model: "test-model" },
      { type: "effort", effort: "high" },
      { type: "perm", mode: "never" },
      { type: "permission_profile", profile: ":workspace-write" },
      { type: "fast", on: false },
      { type: "state", state: "idle" },
    ]) send({ sid: SID, seq: ++seq, ...event });
    if (acknowledge) ack(command);
  }

  await page.addInitScript(() => {
    localStorage.setItem("cc_remote_engine", "codex");
    localStorage.setItem("cc_remote_machine", "default");
  });
  await page.route("**/api/**", (route) => route.fulfill({
    json: { devices: [{ machine_id: "default", label: "Test", online: true }] },
  }));
  await page.routeWebSocket("**/ws**", (route) => {
    socket = route;
    route.onMessage((message) => {
      const command: Command = JSON.parse(String(message));
      commands.push(command);
      switch (command.type) {
        case "hello":
          send({ type: "hello", role: "wrapper", wrapper_generation: GENERATION });
          surface();
          break;
        case "ping":
          send({ type: "pong", n: command.n });
          break;
        case "list_sessions":
          send({
            type: "session_list", engine: command.engine, space: command.space ?? "code",
            request_id: command.cmd_id, default_codex_profile_id: "default",
            codex_profiles: [{ id: "default", label: "Default", is_default: true }],
            sessions: [{
              session_id: SID, summary: "Restore test", cwd: "/tmp/test-project",
              last_modified: "1", state: "idle", engine: "codex", space: "code",
              codex_profile_id: "default",
            }],
          });
          break;
        case "get_history":
          send({
            type: "history", sid: SID, session_id: SID, events: [], turns: historyTurns,
            detail: "summary", has_more: false, revision: "history-1", generation: GENERATION,
            build_seq: ++historyBuildSeq, live_seq: seq,
            oldest_id: historyTurns[0]?.id ?? null,
            newest_id: historyTurns.at(-1)?.id ?? null,
          });
          break;
        case "get_models":
          send({
            type: "models", engine: "codex", codex_profile_id: "default",
            models: owner === "remote" ? [{
              id: "test-model", display_name: "Test model", description: "",
              efforts: ["high"], default_effort: "high", is_default: true,
            }] : [],
          });
          break;
        case "get_engine_capabilities":
          send({
            type: "engine_capabilities", engine: "codex", space: "code",
            request_id: command.cmd_id, items: [], errors: [], notes: [],
            cwd: command.cwd, skills_only: command.skills_only,
            codex_profile_id: "default",
          });
          break;
        case "switch_session":
          if (owner === "remote") {
            if (command.cmd_id) {
              restores.push(command);
              return; // Test controls the tracked resume and its final ACK.
            }
            // Reconnect also pre-warms the outbox's targets without an ACK.
            // These metadata frames must not unlock the tracked restoration.
            completeRestore(command, false);
            return;
          }
          send({ type: "snapshot", sid: SID, cc_session_id: SID, state: "idle",
            generation: GENERATION, tail_text: "", cwd: "/tmp/test-project" });
          send({ type: "session_focus", sid: SID, session_id: SID, cwd: "/tmp/test-project" });
          break;
        case "set_codex_control_surface":
          owner = command.target as typeof owner;
          send({ type: "codex_control_surface_state", active: "desktop",
            state: owner === "remote" ? "acquiring" : "releasing",
            target: owner, revision: ++revision });
          revision += 1;
          surface();
          break;
        case "query":
          historyTurns.push({
            id: command.msg_id, clientMsgId: command.msg_id, prompt: command.prompt,
            blocks: [], done: false, detailLoaded: true, detailEventCount: 0,
          });
          send({ type: "user_msg", sid: SID, seq: ++seq,
            msg_id: command.msg_id, prompt: command.prompt });
          break;
      }
      if (command.cmd_id) ack(command);
    });
  });
  page.on("dialog", (dialog) => dialog.accept());
  await page.goto("/tests/control-surface-browser.html");
  await expect(page.locator(".composer textarea")).toBeDisabled();
  await expect(page.locator(".codex-surface-toggle")).toHaveText("Desktop");
  await expect.poll(() => commands.some((command) => command.type === "switch_session"))
    .toBe(true);

  return {
    commands,
    restores,
    ack,
    surface,
    disconnect: () => socket.close({ code: 1012, reason: "test reconnect" }),
    completeRestore,
    advanceLiveSequence() {
      seq = 500;
      send({ type: "fast", sid: SID, seq, on: true });
    },
    failRestore(command: Command) {
      send({ type: "error", sid: SID, code: "cc_crash", request_id: command.cmd_id,
        message: "Codex 会话暂时无法打开，请稍后重试。" });
      ack(command);
    },
  };
}

test("Codex Web handoff restores the focused session before enabling mobile send", async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  const mock = await mockControlSurface(page);
  await expect(page.locator(".composer")).toContainText("档位未就绪");
  await page.locator(".codex-surface-toggle").click();
  await expect.poll(() => mock.restores.length).toBe(1);
  const restore = mock.restores[0];
  expect(restore.session_id).toBe(SID);
  expect(mock.commands.some((command) => command.type === "get_models"
    && mock.commands.indexOf(command) > mock.commands.findIndex(
      (item) => item.type === "set_codex_control_surface"))).toBe(true);
  const input = page.locator(".composer textarea");
  await expect(input).toBeDisabled();
  await expect(input).toHaveAttribute("placeholder", "正在恢复当前 Codex 会话…");
  mock.completeRestore(restore, false);
  await expect(page.locator(".composer")).toContainText("Test model");
  await expect(page.locator(".composer")).toContainText("high");
  await expect(page.locator(".composer")).toContainText("标准");
  await expect(input).toBeDisabled();
  mock.ack(restore);
  await expect(input).toBeEnabled();
  await input.fill("send after handoff");
  await input.press("Enter");
  await expect.poll(() => mock.commands.filter((command) => command.type === "query")
    .map((command) => command.prompt)).toEqual(["send after handoff"]);
  mock.surface();
  await expect(page.locator(".codex-surface-toggle")).toHaveText("Web");
  expect(mock.restores).toHaveLength(1);
});

test("Codex failed handoff resume stays locked after ACK and can be retried", async ({ page }) => {
  await page.setViewportSize({ width: 1200, height: 900 });
  const mock = await mockControlSurface(page);
  await page.locator(".codex-surface-toggle").click();
  await expect.poll(() => mock.restores.length).toBe(1);
  mock.failRestore(mock.restores[0]);
  const input = page.locator(".composer textarea");
  await expect(input).toBeDisabled();
  await expect(input).toHaveAttribute("placeholder", /未完成.*重新选择会话重试/);
  await page.locator(".surface-head-title").click();
  await page.locator(".scard").filter({ hasText: "Restore test" }).click();
  await expect.poll(() => mock.restores.length).toBe(2);
  expect(mock.restores[1].cmd_id).not.toBe(mock.restores[0].cmd_id);
  mock.ack(mock.restores[0]);
  await expect(input).toBeDisabled();
  mock.completeRestore(mock.restores[1]);
  await expect(input).toBeEnabled();
});

test("Codex reconnect restores the current Web session before accepting another message", async ({ page }) => {
  const mock = await mockControlSurface(page);
  await page.locator(".codex-surface-toggle").click();
  await expect.poll(() => mock.restores.length).toBe(1);
  mock.completeRestore(mock.restores[0]);
  const input = page.locator(".composer textarea");
  await expect(input).toBeEnabled();

  await mock.disconnect();
  await expect(input).toBeDisabled();
  await expect.poll(() => mock.restores.length, { timeout: 10_000 }).toBe(2);
  expect(mock.restores[1].session_id).toBe(SID);
  expect(mock.restores[1].cmd_id).not.toBe(mock.restores[0].cmd_id);
  await expect(input).toHaveAttribute("placeholder", "正在恢复当前 Codex 会话…");
  mock.completeRestore(mock.restores[1]);
  await expect(input).toBeEnabled();
  await input.fill("send after reconnect");
  await input.press("Enter");
  await expect.poll(() => mock.commands.filter((command) => command.type === "query")
    .map((command) => command.prompt)).toEqual(["send after reconnect"]);
});

test("Codex Web Desktop Web roundtrip accepts a fresh session event sequence", async ({ page }) => {
  const mock = await mockControlSurface(page);
  await page.locator(".codex-surface-toggle").click();
  await expect.poll(() => mock.restores.length).toBe(1);
  mock.completeRestore(mock.restores[0], true, true);
  const input = page.locator(".composer textarea");
  await expect(input).toBeEnabled();
  mock.advanceLiveSequence();
  await expect(page.locator(".composer")).toContainText("快速");

  await page.locator(".codex-surface-toggle").click();
  await expect(page.locator(".codex-surface-toggle")).toHaveText("Desktop");
  await expect(input).toBeDisabled();
  await page.locator(".codex-surface-toggle").click();
  await expect.poll(() => mock.restores.length).toBe(2);
  await expect(input).toBeDisabled();
  mock.completeRestore(mock.restores[1], false, true);
  // Same wrapper generation, new context: seq 5 must replace the old seq 500.
  await expect(page.locator(".composer")).toContainText("标准");
  await expect(input).toBeDisabled();
  mock.ack(mock.restores[1]);
  await expect(input).toBeEnabled();
  await input.fill("send after roundtrip");
  await input.press("Enter");
  await expect.poll(() => mock.commands.filter((command) => command.type === "query")
    .map((command) => command.prompt)).toEqual(["send after roundtrip"]);
  await expect(page.getByText("send after roundtrip", { exact: true })).toBeVisible();
});
