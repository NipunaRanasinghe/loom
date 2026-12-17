import { forwardRef, useImperativeHandle, useState } from "react";
import { Button } from "@clickhouse/click-ui/Button";
import { NumberField } from "@clickhouse/click-ui/NumberField";
import { Select } from "@clickhouse/click-ui/Select";
import type { NamespaceInfo, NamespaceRegisterFields, ProposalPolicy } from "../api";
import { oneOf } from "../lib/oneOf";
import { notAPerson } from "../lib/reviewPolicy";
import { useStore } from "../lib/state";

/** The review rules `namespace.register` takes. */
export type ReviewPolicy = NonNullable<NamespaceRegisterFields["review_policy"]>;

interface Props {
  namespace: NamespaceInfo;
  locked: boolean;
  /** Why the dialog is locked for the caller; null for a caller who may change it. */
  lockedReason: string | null;
  save: (patch: Partial<NamespaceRegisterFields>) => Promise<void>;
  /** Saves the review rule and reads the row again: the refusal's words, or null once saved. */
  saveReviewPolicy: (value: ReviewPolicy) => Promise<string | null>;
}

export interface PolicyControlsHandle {
  cancelDrafts: () => boolean;
}

// What a namespace with no stored policy runs with.
const DEFAULT_POLICY: ProposalPolicy = { mode: "manual", min_passes: 2, max_fails: 0, reject_after_fails: 0 };

type Count = "min_passes" | "max_fails" | "reject_after_fails";
// The range the server takes for each count.
const LOWEST: Record<Count, number> = { min_passes: 1, max_fails: 0, reject_after_fails: 0 };
const HIGHEST = 1000;
const NO_DRAFTS: Record<Count, string | null> = { min_passes: null, max_fails: null, reject_after_fails: null };

// The stored sweep is true, false or null; a Select's values are strings.
const SWEEP = [
  ["inherit", "Let Loom decide", null],
  ["always", "Always", true],
  ["never", "Never", false],
] as const;

// The stored switch is true, false or null, and null counts; a Select's values are strings.
const USER_CORRECTIONS = [
  ["counted", "Counted (default)", true],
  ["off", "Off", false],
] as const;

// The rules this dashboard sets, with the words the control shows for each.
const REVIEW_POLICIES = [
  ["off", "Off"],
  ["independent", "On"],
] as const;

// Which writers the rule covers, as `loom proposals review-policy` says it.
const REVIEW_COVERS =
  "Shared-memory writes by service accounts (tokens made for agents, scripts and CI) and by Loom's own pipelines wait for a person. An agent signed in as a person writes as that person and is not covered. While it is off, an admin also accepts their own proposals and publishes their own skill drafts, recorded as their own.";
const SIGN_IN_OFF = "Sign-in is off on this server, so independent review cannot be turned on.";
const NOT_A_PERSON = "A service account cannot change this. Sign in as a person.";

/** A memory namespace's review rule. The server takes a change of it only from a signed-in
 *  person who administers the namespace: any other caller sees the stored rule, read-only,
 *  with the reason. A pick of On first says what the rule changes and saves from there; a
 *  pick of Off saves at once. */
function ReviewPolicyControl({
  stored,
  locked,
  lockedReason,
  save,
}: {
  stored: string;
  locked: boolean;
  lockedReason: string | null;
  save: (value: ReviewPolicy) => Promise<string | null>;
}) {
  const whoami = useStore((s) => s.whoami);
  // The control's own reason is said under it. The dialog's is in view once, at its top:
  // here it is the Select's description.
  const own = whoami?.authenticated === false ? SIGN_IN_OFF : notAPerson(whoami) ? NOT_A_PERSON : null;
  const reason = own ?? lockedReason;
  // On was picked and is not saved yet.
  const [picking, setPicking] = useState(false);
  const pending = picking && stored !== "independent";
  // The words of the last refused save, until the next pick.
  const [refused, setRefused] = useState<string | null>(null);
  const send = async (value: ReviewPolicy) => {
    const said = await save(value);
    setPicking(false);
    setRefused(said);
  };
  // A stored rule this dashboard does not set is listed by its name, so the control shows
  // what is stored; it reads as on, and a pick of On or Off replaces it.
  const options = [
    ...REVIEW_POLICIES.map(([value, label]) => ({ value: value as string, label: label as string })),
    ...(REVIEW_POLICIES.some(([value]) => value === stored) ? [] : [{ value: stored, label: stored }]),
  ];

  return (
    <div>
      <Select
        label="Independent review"
        value={pending ? "independent" : stored}
        disabled={locked || reason !== null}
        triggerProps={{
          "aria-describedby": reason ? "ns-review-policy-hint ns-review-policy-reason" : "ns-review-policy-hint",
        }}
        onSelect={(v) => {
          const next = oneOf(
            REVIEW_POLICIES.map(([value]) => value),
            v,
          );
          setRefused(null);
          setPicking(next === "independent");
          if (next === "off" && stored !== "off") void send("off");
        }}
        options={options}
      />
      <p id="ns-review-policy-hint" className="mt-1.5 text-xs leading-relaxed text-text-muted">
        {REVIEW_COVERS}
      </p>
      {reason && (
        <p id="ns-review-policy-reason" className={own ? "mt-1 text-xs text-text-muted" : "sr-only"}>
          {reason}
        </p>
      )}
      {refused && (
        <p role="alert" className="mt-1 text-xs text-danger">
          {refused}
        </p>
      )}
      {pending && (
        <div className="mt-2 space-y-2 rounded-md border border-border p-3 text-sm" data-testid="review-policy-on">
          <p className="m-0">With independent review on:</p>
          <ul className="m-0 list-disc space-y-0.5 pl-5">
            <li>New shared facts from service accounts and pipelines become proposals.</li>
            <li>
              They cannot revise a shared fact, settle a conflict between shared rows or save the namespace guide.
            </li>
            <li>A fact is changed through a correction that a person accepts, or by a person.</li>
            <li>A proposal or a skill draft is accepted or published by an admin other than its author.</li>
          </ul>
          <div className="flex gap-2">
            <Button type="primary" htmlType="button" onClick={() => void send("independent")} disabled={locked}>
              Save
            </Button>
            <Button type="secondary" htmlType="button" onClick={() => setPicking(false)} disabled={locked}>
              Cancel
            </Button>
          </div>
        </div>
      )}
    </div>
  );
}

/** A memory namespace's proposal policy, its review rule and its coverage sweep, in the
 *  settings dialog. */
export const NamespacePolicyControls = forwardRef<PolicyControlsHandle, Props>(function NamespacePolicyControls(
  { namespace, locked, lockedReason, save, saveReviewPolicy },
  ref,
) {
  const policy = namespace.proposal_policy ?? DEFAULT_POLICY;
  // A count's text while it is being edited; a count with no draft shows the stored one.
  const [drafts, setDrafts] = useState(NO_DRAFTS);

  // The dialog's Escape handler asks first: Escape restores a typed count before it closes.
  useImperativeHandle(
    ref,
    () => ({
      cancelDrafts() {
        if (Object.values(drafts).every((text) => text === null)) return false;
        setDrafts(NO_DRAFTS);
        return true;
      },
    }),
    [drafts],
  );

  // Blur (and Enter, which blurs) commits a whole number in the count's range that differs
  // from the stored one; anything else reverts without a request. The server replaces the
  // policy whole, so the other three fields go with it.
  const commit = async (count: Count) => {
    const text = drafts[count];
    if (text === null) return;
    const value = Number(text);
    const inRange = Number.isInteger(value) && value >= LOWEST[count] && value <= HIGHEST;
    if (text.trim() !== "" && inRange && value !== policy[count]) {
      await save({ proposal_policy: { ...policy, [count]: value } });
    }
    setDrafts((current) => ({ ...current, [count]: null }));
  };

  const countField = (count: Count, id: string, label: string, hintId: string) => (
    <NumberField
      id={id}
      label={label}
      aria-describedby={hintId}
      min={String(LOWEST[count])}
      max={String(HIGHEST)}
      step="1"
      value={drafts[count] ?? String(policy[count])}
      disabled={locked}
      onChange={(text) => setDrafts((current) => ({ ...current, [count]: text }))}
      onBlur={() => void commit(count)}
      onKeyDown={(e) => {
        if (e.key === "Enter") e.currentTarget.blur();
      }}
    />
  );

  const sweep = SWEEP.find(([, , stored]) => stored === (namespace.coverage_sweep ?? null)) ?? SWEEP[0];
  const corrections = namespace.user_corrections === false ? USER_CORRECTIONS[1] : USER_CORRECTIONS[0];

  return (
    <>
      <fieldset className="min-w-0 space-y-3">
        <legend className="mb-1 text-sm text-text">Proposals</legend>
        <div>
          <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
            {countField("min_passes", "ns-proposal-min-passes", "Passed graded runs needed", "ns-proposal-ready-hint")}
            {countField("max_fails", "ns-proposal-max-fails", "Failed graded runs allowed", "ns-proposal-ready-hint")}
          </div>
          <p id="ns-proposal-ready-hint" className="mt-1.5 text-xs leading-relaxed text-text-muted">
            A proposal is marked ready to accept after this many graded runs passed and at most this many failed.
          </p>
        </div>
        {/* A Select, as the dialog's other single choices are: each pick saves. */}
        <Select
          label="Rejecting"
          value={policy.mode}
          disabled={locked}
          onSelect={(v) => {
            const mode = oneOf(["manual", "auto"] as const, v);
            if (mode && mode !== policy.mode) void save({ proposal_policy: { ...policy, mode } });
          }}
          options={[
            { value: "manual", label: "By a person only" },
            { value: "auto", label: "Automatically" },
          ]}
        />
        {/* Shown in both modes: the server marks a proposal ready to reject at this count
            whatever the mode, and the stored count rejects once the mode is automatic. */}
        <div>
          {countField(
            "reject_after_fails",
            "ns-proposal-reject-after",
            policy.mode === "auto" ? "Failed graded runs that reject" : "Failed graded runs that mark ready to reject",
            "ns-proposal-reject-hint",
          )}
          <p id="ns-proposal-reject-hint" className="mt-1.5 text-xs leading-relaxed text-text-muted">
            {policy.mode === "auto"
              ? "Reject a proposal after this many failed graded runs. 0 never rejects."
              : "A proposal is marked ready to reject after this many failed graded runs. 0 never marks one."}
          </p>
        </div>
        <p className="m-0 text-xs leading-relaxed text-text-muted">
          Loom never accepts a proposal. An admin of this namespace accepts it: one who did not propose it while
          independent review is on.
        </p>
        <ReviewPolicyControl
          stored={namespace.review_policy || "off"}
          locked={locked}
          lockedReason={lockedReason}
          save={saveReviewPolicy}
        />
      </fieldset>

      <div>
        <Select
          label="Coverage sweep"
          value={sweep[0]}
          disabled={locked}
          triggerProps={{ "aria-describedby": "ns-coverage-sweep-hint" }}
          onSelect={(v) => {
            const next = SWEEP.find(([value]) => value === v);
            if (next && next[0] !== sweep[0]) void save({ coverage_sweep: next[2] });
          }}
          options={SWEEP.map(([value, label]) => ({ value, label }))}
        />
        <p id="ns-coverage-sweep-hint" className="mt-1.5 text-xs leading-relaxed text-text-muted">
          After extracting facts from a conversation, Loom reads the turns no fact came from once more. It finds more
          facts in dense material and costs one more model call. Left to Loom, it runs only on fact-dense turns.
        </p>
      </div>

      <div>
        <Select
          label="User corrections"
          value={corrections[0]}
          disabled={locked}
          triggerProps={{ "aria-describedby": "ns-user-corrections-hint" }}
          onSelect={(v) => {
            const next = USER_CORRECTIONS.find(([value]) => value === v);
            if (next && next[0] !== corrections[0]) void save({ user_corrections: next[2] });
          }}
          options={USER_CORRECTIONS.map(([value, label]) => ({ value, label }))}
        />
        <p id="ns-user-corrections-hint" className="mt-1.5 text-xs leading-relaxed text-text-muted">
          Session captures note each turn where a person corrects their coding agent, and offer to pin a correction they
          repeat. Members see totals only; each person sees their own, and admins see all.
        </p>
      </div>
    </>
  );
});
