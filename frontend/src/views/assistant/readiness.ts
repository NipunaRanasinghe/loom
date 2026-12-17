import type { AssistantReason } from "../../lib/assistantLayout";
import { isRecord } from "../../lib/guards";

/** `token_state`: with auth off, the server has not read its token revocation list or
 *  signing keys recently (server/assistant/app/service.py `TOKEN_STATE_REASONS`), which the next
 *  read that succeeds clears; `provider_failing`: this server's last assistant model call
 *  failed, which the next answer that succeeds clears; `failing`: any other reason, a
 *  configuration to fix. */
export type AssistantCheck = "ready" | "not_configured" | "failing" | "token_state" | "provider_failing";

const TOKEN_STATE_REASONS = new Set(["revocation_list_unready", "signing_keyring_unready"]);

/** The kind a failing assistant check's, or the chat route's refusal's, `reason` is. */
export function failingKind(reason: unknown): "failing" | "token_state" {
  return typeof reason === "string" && TOKEN_STATE_REASONS.has(reason) ? "token_state" : "failing";
}

/** A readiness read's assistant check, and the reason a failing one gives ("" otherwise). */
export interface AssistantState {
  check: AssistantCheck;
  reason: string;
}

/** How long a readiness read may take before it counts as failed. */
export const READINESS_TIMEOUT_MS = 10_000;

/** `/v1/health/ready`'s `assistant` check (server/core/readiness.py), then, when it is ready,
 *  its `assistant_provider` check, never cached, its body read on a 503 as on a 200. The checks
 *  are registered only where an assistant is configured, so a missing one means none is; null
 *  when the read failed, took over READINESS_TIMEOUT_MS, or the body is not readiness. */
export async function readAssistantCheck(signal?: AbortSignal): Promise<AssistantState | null> {
  const ctl = new AbortController();
  const timer = setTimeout(() => ctl.abort(), READINESS_TIMEOUT_MS);
  const stop = () => ctl.abort();
  signal?.addEventListener("abort", stop, { once: true });
  if (signal?.aborted) ctl.abort();
  try {
    const r = await fetch("/v1/health/ready", { cache: "no-store", signal: ctl.signal });
    const body: unknown = await r.json();
    const checks = isRecord(body) && isRecord(body.checks) ? body.checks : null;
    if (!checks) return null;
    const a = checks.assistant;
    if (a === undefined) return { check: "not_configured", reason: "" };
    if (!isRecord(a)) return null;
    if (a.ok === true) {
      // A check of its own, so a dashboard that does not know the reason never reads it as an
      // `assistant` reason, every one of which stops questions.
      const p = checks.assistant_provider;
      return isRecord(p) && p.ok === false
        ? { check: "provider_failing", reason: "provider_failing" }
        : { check: "ready", reason: "" };
    }
    return { check: failingKind(a.reason), reason: typeof a.reason === "string" ? a.reason : "" };
  } catch {
    return null;
  } finally {
    clearTimeout(timer);
    signal?.removeEventListener("abort", stop);
  }
}

/** The reason readiness gives the panel: none when the assistant is ready, when its model
 *  provider failed the last call (only an answer that succeeds clears that, so it never blocks
 *  a question; an answer that fails says why), or when the read failed (the chat route's
 *  refusal then decides). */
export async function readReadiness(signal?: AbortSignal): Promise<AssistantReason | null> {
  const s = await readAssistantCheck(signal);
  return s === null || s.check === "ready" || s.check === "provider_failing" ? null : { kind: s.check };
}
