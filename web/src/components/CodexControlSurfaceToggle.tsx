import type {
  CodexControlSurface,
  CodexControlSurfaceState,
} from "../protocol";


interface Props {
  state: CodexControlSurfaceState | null;
  available: boolean;
  onSwitch: (target: CodexControlSurface) => boolean;
}


export function CodexControlSurfaceToggle({
  state, available, onSwitch,
}: Props) {
  const transitioning = state?.state === "releasing"
    || state?.state === "acquiring";
  const active = state?.active ?? null;
  const target: CodexControlSurface = state?.state === "blocked" && state.target
    ? state.target
    : active === "remote" ? "desktop" : "remote";
  const disabled = !available || state === null || transitioning;
  const label = state === null ? "同步中"
    : transitioning ? "切换中"
      : active === "remote" ? "Web" : "Desktop";
  const detail = state?.reason
    ?? (active === "remote"
      ? "当前由 cc-remote 网页控制；点击交给 Codex Desktop。"
      : "当前由 Codex Desktop 控制；点击切回 cc-remote 网页。");
  const confirmMessage = target === "desktop"
    ? "将释放全部 Codex Code 网页会话并停止共享后台。正在运行的任务必须先结束，共享 Codex 后台也会停止。继续交给 Codex Desktop？"
    : "请先完全退出 Codex Desktop。确认后 cc-remote 将重新接管全部 Codex Code 会话。继续？";

  return (
    <button
      type="button"
      className={`codex-surface-toggle owner-${active ?? "unknown"}${transitioning ? " switching" : ""}${state?.state === "blocked" ? " blocked" : ""}`}
      disabled={disabled}
      title={detail}
      aria-label={`Codex Code 控制位置：${label}。${detail}`}
      onClick={() => {
        if (!window.confirm(confirmMessage)) return;
        onSwitch(target);
      }}>
      <span className="codex-surface-dot" />
      <span className="codex-surface-label">{label}</span>
    </button>
  );
}
