import { $env } from "@oh-my-pi/pi-utils/env";

/** Minimal UI-capability fields needed to decide whether bash can use the local PTY overlay. */
export interface BashPtyContext {
	hasUI?: boolean;
	ui?: { supportsEditor?: boolean };
}

/**
 * Return whether a bash tool call should use the local interactive PTY overlay.
 * ACP's extension UI sets `supportsEditor: false` and cannot host that overlay;
 * `hasUI` there only means a form or approval can be held for an external answer.
 */
export function canUseInteractiveBashPty(pty: boolean, ctx: BashPtyContext | undefined): boolean {
	if (!pty) return false;
	if ($env.PI_NO_PTY === "1") return false;
	if (ctx?.hasUI !== true || ctx.ui === undefined) return false;
	if (ctx.ui.supportsEditor === false) return false;
	return true;
}
