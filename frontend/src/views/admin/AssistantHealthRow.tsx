import { useEffect, useState } from "react";
import { Alert } from "../../components/ui";
import { healthProblems } from "../../components/ProblemsBanner";
import { settingUp } from "../../lib/assistantDock";
import { hasPlatformAdminClaim } from "../../lib/role";
import { sharedHealth } from "../../lib/sharedReads";
import { useStore } from "../../lib/state";
import { readAssistantCheck, type AssistantCheck, type AssistantState } from "../assistant/readiness";

const SAID: Record<AssistantCheck, string> = {
  ready: "The assistant is ready.",
  not_configured: "The native assistant is disabled (LOOM_ASSISTANT_ENABLED).",
  // Readiness names the reason; this line is for a failing check that gives none.
  failing: "The native assistant cannot answer. Check its provider configuration in Health.",
  token_state:
    "The native assistant cannot answer yet: this server has not read its token revocation list or signing keys from ClickHouse recently. This clears once it does.",
  provider_failing:
    "The assistant's last model call on this server failed: the provider refused or failed it, or the answer passed its output bound. Questions can still be asked, and the next answer that succeeds clears this; the provider's own problem names its error.",
};

/**
 * Health's Assistant row: this server's readiness check for the assistant, a failing
 * configuration named by the reason that same read gives, and, when `/v1/health` lists the
 * assistant's problem, its fix (not for an out-of-date token state, which the row's own line
 * says in full: the fix leads with the provider configuration).
 * A platform admin sees it whenever readiness can be read; anyone else only while the
 * assistant cannot answer, its configuration failing or its token state out of date. The
 * assistant panel's "see Health" links land on it (`data-focus-key="health-assistant"`);
 * while its read is in flight it marks itself pending, so the arrival waits for it rather
 * than for a timeout.
 */
export function AssistantHealthRow() {
  const whoami = useStore((s) => s.whoami);
  const platform = hasPlatformAdminClaim(whoami);
  const [state, setState] = useState<AssistantState | null | "reading">("reading");
  const [fix, setFix] = useState("");
  useEffect(() => {
    const ctl = new AbortController();
    void readAssistantCheck(ctl.signal).then((s) => {
      if (!ctl.signal.aborted) setState(s);
    });
    sharedHealth()
      .then((h) => {
        const p = h ? healthProblems(h).find((x) => x.code === "assistant_service_failing") : undefined;
        if (!ctl.signal.aborted) setFix(p ? p.fix : "");
      })
      .catch(() => {
        /* no fix sentence: the row says what readiness says */
      });
    return () => ctl.abort();
  }, []);
  if (state === "reading") return <span data-focus-pending="health-assistant" hidden />;
  if (state === null) return null;
  const { check, reason } = state;
  // A provider that failed the last call leaves the assistant answering: shown to platform admins.
  const shown = platform || (check !== "provider_failing" && settingUp(check));
  if (!shown) return null;
  return (
    <section data-focus-key="health-assistant" tabIndex={-1} className="mb-5" aria-label="Assistant">
      <Alert
        state={check === "ready" ? "success" : "warning"}
        text={
          <>
            <strong>Assistant:</strong>{" "}
            {check === "failing" && reason ? `The native assistant cannot answer: ${reason}.` : SAID[check]}
            {fix && check === "failing" && <span className="block mt-1 break-words">{fix}</span>}
          </>
        }
      />
    </section>
  );
}
