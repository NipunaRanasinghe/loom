import { Suspense, lazy, useEffect, useMemo, useRef, useState } from "react";
import { flushView, installVitals, startView } from "./lib/vitals";
import { ReloadBar } from "./components/ReloadBar";
import { sharedMine, sharedHealth } from "./lib/sharedReads";
import { SkeletonCard } from "./components/Skeleton";
import { Loading, LoadingSkeleton } from "./components/ui";
import {
  getSavedNamespace,
  authOffWhoami,
  defaultNamespace,
  isProxyMode,
  isAuthDisabled,
  setToken,
  hasToken,
  clearToken,
  forgetToken,
  onSignInRejected,
  onTokenStored,
  setPageOwner,
  signedOut,
  storedToken,
  type MyNamespaceEntry,
  type WhoAmI,
} from "./api";
import { hasPlatformAdminClaim } from "./lib/role";
import {
  authOffLanding,
  canReadNamespace,
  deepLinkNamespace,
  isCollectionName,
  isMemoryNamespace,
  kindOf,
  landableClaims,
  landingTarget,
  needsMemoryNamespace,
  needsNamespace,
  reachableNamespaces,
  roleWord,
} from "./lib/namespace";
import {
  claimsFromToken,
  provisionalNamespace,
  rememberKinds,
  sameAccount,
  takeLinkToken,
  takeSignInStarted,
  takeSsoAsk,
} from "./lib/boot";
import { pendingKey, readWaiting, settleWaiting } from "./lib/waitingRequests";
import { allGrants } from "./lib/grantPages";
import { mySpellings, namesMe } from "./lib/grantSubject";
import { RANK, type MinRole } from "./lib/canCall";
import { optionalLazy } from "./lib/optionalLazy";
import { helpAddressDocs } from "./lib/docsLinks";
import { VIEW_LOADERS, preloadView } from "./views/registry";
import {
  useStore,
  pathnameView,
  linkedNamespace,
  addressPageNamespace,
  collectionLinkView,
  entryNamesThread,
  urlParam,
} from "./lib/state";
import { arriveAt, readPlace, restorePlace } from "./lib/place";
import { useKeyboard } from "./lib/hooks";
import { NetworkProgress } from "./components/NetworkProgress";
import { Sidebar } from "./layout/Sidebar";
import { Header } from "./layout/Header";
import { MobileNav } from "./layout/MobileNav";
import { ToastViewport, toast, toastError } from "./components/Toast";
import { PendingRequestBanner } from "./components/PendingRequestBanner";
import {
  assistantAddress,
  assistantPopstate,
  bootDock,
  loadDockRuntime,
  openAssistantSoon,
  useDock,
} from "./lib/assistantDock";

import { reloadPage } from "./lib/navigation";
import { endSession, lostReason, sessionEndedNote, whoamiWhenReady } from "./lib/session";
import { takeWorkerConnectReturn } from "./lib/workerConnect";

onSignInRejected(endSession);
// A call carries only the token of the person whose page this is.
useStore.subscribe((s) => setPageOwner(s.whoami));
// A sign-in, a dropped token or a sign-out in another tab reaches this one from the first
// moment (a proxy's header and an auth-off install keep no token; before boot has an
// identity, boot's own checks decide).
// Its handler ships in the session card's chunk; one that cannot load reloads, and the
// fresh page decides on the stored token.
onTokenStored((token, before) => {
  if (!isProxyMode() && !isAuthDisabled())
    void sessionCard.then((m) => (m?.tokenChangedElsewhere ?? reloadPage)(token, before));
});

// One view per chunk, so a person opening Memories does not pay for the code index
// explorer, the graph and every admin page. React.lazy loads a view the first time it is
// shown, through the loader boot preloads it with (views/registry.ts); the shell (header,
// sidebar, store) is what every page pays for.
const Recent = lazy(() => VIEW_LOADERS.memories().then((m) => ({ default: m.Recent })));
const RecallLab = lazy(() => VIEW_LOADERS.recall().then((m) => ({ default: m.RecallLab })));
const CopyRules = lazy(() => VIEW_LOADERS["copy-rules"]().then((m) => ({ default: m.CopyRules })));
const Profile = lazy(() => VIEW_LOADERS.profile().then((m) => ({ default: m.Profile })));
const Documents = lazy(() => VIEW_LOADERS.knowledge().then((m) => ({ default: m.Documents })));
const Skills = lazy(() => VIEW_LOADERS.skills().then((m) => ({ default: m.Skills })));
const Conversations = lazy(() => VIEW_LOADERS.sessions().then((m) => ({ default: m.Conversations })));
const Runs = lazy(() => VIEW_LOADERS.runs().then((m) => ({ default: m.Runs })));
const GraphExplorer = lazy(() => VIEW_LOADERS.graph().then((m) => ({ default: m.GraphExplorer })));
const Sharing = lazy(() => VIEW_LOADERS.sharing().then((m) => ({ default: m.Sharing })));
const Browse = lazy(() => VIEW_LOADERS.browse().then((m) => ({ default: m.Browse })));
const CodeView = lazy(() => VIEW_LOADERS.code().then((m) => ({ default: m.CodeView })));
const Setup = lazy(() => VIEW_LOADERS.setup().then((m) => ({ default: m.Setup })));
const ConnectedAccounts = lazy(() =>
  VIEW_LOADERS["connected-accounts"]().then((m) => ({ default: m.ConnectedAccounts })),
);
const WorkerConnectCallback = lazy(() =>
  VIEW_LOADERS["worker-connect"]().then((m) => ({ default: m.WorkerConnectCallback })),
);
const Tasks = lazy(() => VIEW_LOADERS.tasks().then((m) => ({ default: m.Tasks })));
const ReviewQueue = lazy(() => VIEW_LOADERS["admin:review_queue"]().then((m) => ({ default: m.ReviewQueue })));
const Health = lazy(() => VIEW_LOADERS["admin:health"]().then((m) => ({ default: m.Health })));
const Blacklist = lazy(() => VIEW_LOADERS["admin:guardrails"]().then((m) => ({ default: m.Blacklist })));
const Policies = lazy(() => VIEW_LOADERS["admin:policies"]().then((m) => ({ default: m.Policies })));
const Suites = lazy(() => VIEW_LOADERS["admin:suites"]().then((m) => ({ default: m.Suites })));
const LegalHolds = lazy(() => VIEW_LOADERS["admin:legal_holds"]().then((m) => ({ default: m.LegalHolds })));
const Audit = lazy(() => VIEW_LOADERS["admin:activity"]().then((m) => ({ default: m.Audit })));
const Spending = lazy(() => VIEW_LOADERS["admin:usage"]().then((m) => ({ default: m.Spending })));
const Agents = lazy(() => VIEW_LOADERS["admin:agents"]().then((m) => ({ default: m.Agents })));
const AdminUsersView = lazy(() => VIEW_LOADERS["admin:users"]().then((m) => ({ default: m.Users })));
const Orgs = lazy(() => VIEW_LOADERS["admin:orgs"]().then((m) => ({ default: m.Orgs })));
const DeploymentSettings = lazy(() =>
  VIEW_LOADERS["admin:settings"]().then((m) => ({ default: m.DeploymentSettings })),
);
const Transfers = lazy(() => VIEW_LOADERS["admin:transfers"]().then((m) => ({ default: m.Transfers })));
// The shell's own optional surfaces load when first needed, not with every page. The
// memory inspector (47 kB of source) opens on a card click; the token gate shows only
// when signed out; the profile dialog opens on a click.
const MemoryInspector = lazy(() =>
  import("./components/MemoryInspector").then((m) => ({ default: m.MemoryInspector })),
);
const ProfileSectionDialog = lazy(() =>
  import("./flows/ProfileSectionDialog").then((m) => ({ default: m.ProfileSectionDialog })),
);
const TokenGate = lazy(() => import("./flows/TokenGate").then((m) => ({ default: m.TokenGate })));
const LinkTokenConfirm = lazy(() => import("./flows/TokenGate").then((m) => ({ default: m.LinkTokenConfirm })));
// The expired-session card's chunk is fetched as the app loads, from the build that served
// it: it shows on a long-lived tab, the one most likely to predate a deploy, and a chunk
// first asked for then would be gone and its stale-chunk reload would lose the page.
// Should that fetch fail, no card shows (each view's error still says the session ended),
// rather than an error page in place of the page.
const sessionCard = import("./components/SessionExpiredBar").catch(() => ({
  default: () => null,
  tokenChangedElsewhere: reloadPage,
}));
const SessionExpiredBar = optionalLazy(
  () => sessionCard,
  (m) => m.default,
);
// The confirm dialog and Click UI's Modal load apart from the shell, asked for at the first
// render. Every caller of confirmAction is in a chunk that imports this one, so the viewport's
// code has arrived before a caller's has. Should the chunk not load, confirmAction asks with
// the browser's own confirm.
const ConfirmViewport = optionalLazy(
  () => import("./components/ConfirmDialog"),
  (m) => m.ConfirmViewport,
);
// The health problems banner shows on a degraded deployment only, from its own chunk.
const ProblemsBanner = optionalLazy(
  () => import("./components/ProblemsBanner"),
  (m) => m.ProblemsBanner,
);

// The skip controls, shown on focus.
const SKIP =
  "sr-only focus:not-sr-only focus:fixed focus:top-2 focus:left-2 focus:z-[60] focus:px-3 focus:py-1.5 focus:bg-accent focus:text-on-accent focus:rounded-sm focus:shadow-lg text-xs font-medium";

// The assistant panel and its behaviour load the first time it opens (lib/assistantDock.ts).
const AssistantPanel = lazy(() => import("./layout/AssistantPanel").then((m) => ({ default: m.AssistantPanel })));

const NamespaceNoAccess = lazy(() =>
  import("./components/NamespaceNoAccess").then((m) => ({ default: m.NamespaceNoAccess })),
);
// A memory view's page on a code or tracker namespace, or none: a page of its own, as
// the views are.
const MemoryScopeMissing = lazy(() =>
  import("./components/MemoryScopeMissing").then((m) => ({ default: m.MemoryScopeMissing })),
);

export default function App() {
  const authed = useStore((s) => s.authed);
  const whoami_ = useStore((s) => s.whoami);
  const identity = useStore((s) => s.identity);
  const view = useStore((s) => s.view);
  const denied = useStore((s) => s.deniedNamespace);
  // Scroll to top when the view changes — once per navigation, not per commit of <main>:
  // each scrollTo forces a synchronous layout (~40 ms at 4x CPU).
  const mainRef = useRef<HTMLElement | null>(null);
  // Only a navigation scrolls. The boot applying the URL's view is not one — a fresh
  // document is at the top, and a scrollTo there would flush layout for nothing (42 ms at
  // 4x on the Repositories, Graph and Profile boots). `navSeq` counts navigations.
  // Back and Forward do not count: they restore the place the entry remembers (below).
  // A navigation also moves the focus to the new page's h1 and says where it went.
  const navSeq = useStore((s) => s.navSeq);
  // What a source worker profile's authorization server returned leaves the address in
  // the first effect, before any effect below sends a request that would carry it.
  useEffect(takeWorkerConnectReturn, []);
  useEffect(() => {
    if (navSeq === 0) return;
    mainRef.current?.scrollTo({ top: 0, behavior: "auto" });
    const s = useStore.getState();
    arriveAt(s.navNote, s.arriveFocus);
  }, [navSeq]);
  // The dashboard reports its own paint — one ui.vitals row per view, posted when the
  // view ends (a navigation, the page hiding), never inside the view's own measured
  // window.
  const buildRef = useRef("");
  useEffect(() => {
    installVitals();
  }, []);
  useEffect(() => {
    if (!authed) return;
    sharedHealth()
      .then((h) => {
        buildRef.current = typeof h?.build_commit === "string" ? h.build_commit : "";
      })
      .catch(() => {
        /* unknown build */
      });
  }, [authed]);
  useEffect(() => {
    if (!authed || !identity?.org || !identity?.namespace) return;
    const id = { org: identity.org, namespace: identity.namespace };
    startView(view);
    const onHide = () => flushView(id, buildRef.current);
    window.addEventListener("pagehide", onHide);
    return () => {
      window.removeEventListener("pagehide", onHide);
      flushView(id, buildRef.current);
    };
  }, [view, authed, identity?.org, identity?.namespace]);

  const inspectedKey = useStore((s) => s.inspectedMemoryKey);
  const inspectedAgent = useStore((s) => s.inspectedAgent);
  const inspectedOwner = useStore((s) => s.inspectedOwner);
  const inspectedScope = useStore((s) => s.inspectedScope);
  // Override agent with the writer's identity (captured when the list-view
  // card was clicked) so strict-tuple memory.get doesn't 404 on cross-agent
  // rows. Memoised: a fresh object every render would replay the inspector's seven reads
  // on any App re-render.
  const inspectorIdentity = useMemo(
    () =>
      identity
        ? {
            ...identity,
            namespace: inspectedScope?.namespace ?? identity.namespace,
            ...(inspectedAgent ? { agent: inspectedAgent } : {}),
            // A row filed under a user or session is read under them, or memory.get misses it.
            ...(inspectedOwner ?? {}),
          }
        : null,
    [identity, inspectedAgent, inspectedOwner, inspectedScope],
  );
  const inspect = useStore((s) => s.inspect);
  // A memory is read in a namespace: with none picked and none named by how it was opened,
  // there is none to read it in (memory.get requires one), and the drawer stays closed.
  const inspecting = !!inspectedKey && !!inspectorIdentity?.namespace && !denied;
  const setAuthed = useStore((s) => s.setAuthed);
  const gateReason = useStore((s) => s.gateReason);
  const sessionExpired = useStore((s) => s.sessionExpired);
  const setWhoami = useStore((s) => s.setWhoami);
  // Boot settles the identity (a provisional namespace, then the answer): not a switch, so
  // the deep link's memory or thread stays open.
  const bootIdentity = useStore((s) => s.bootIdentity);
  const arriveFromHistory = useStore((s) => s.arriveFromHistory);
  const bootView = useStore((s) => s.bootView);
  const inspectedProfileLabel = useStore((s) => s.inspectedProfileLabel);
  // A Loom page's ask to start SSO (`?sign_in=sso`), taken from the address at boot.
  const [ssoAsked, setSsoAsked] = useState(false);
  // A link token boot holds, unstored, until the person says whose account to sign in as.
  const [linkAsk, setLinkAsk] = useState<{
    subject: string | null;
    org: string | null;
    /** The token this browser held when the question was put. */
    held: string | null;
    answer: (ok: boolean) => void;
  } | null>(null);

  // Escape closes the memory inspector from anywhere on the page. Bound only while it is
  // mounted, so it does not take the key (and preventDefault it) from a view or a component
  // that handles Escape itself.
  useKeyboard({ Escape: () => inspect(null) }, authed && inspecting);

  // Browser back/forward: the view from the URL, then the place the entry remembers — the
  // scroll of <main>, the memory in the drawer, the focused element. A move inside one
  // view (the Graph's walks) restores only what the entry remembers, and its address names
  // the page's namespace after a switch made since; an entry that names a thread reopens it.
  useEffect(() => {
    if (!authed) return;
    const sync = (e: PopStateEvent) => {
      // The assistant's phone sheet has an entry of its own: leaving it restores nothing
      // (the sheet put the focus back on its launcher), and an overlay closes on Back.
      if (assistantPopstate(e.state)) return;
      const v = pathnameView();
      if (!v) {
        // A /help entry an earlier build pushed: its page on the docs site.
        const docs = helpAddressDocs(window.location);
        if (docs) return window.location.replace(docs);
        // An /assistant entry (an earlier build pushed it): the landing page, the assistant over it.
        if (assistantAddress()) void loadDockRuntime().then((m) => m.openFromAssistantAddress(true));
        return;
      }
      const changed = v !== useStore.getState().view;
      const place = readPlace(e.state);
      if (!changed && !place && !entryNamesThread(v)) return addressPageNamespace();
      arriveFromHistory(v, place);
      restorePlace(place, changed);
    };
    window.addEventListener("popstate", sync);
    return () => window.removeEventListener("popstate", sync);
  }, [authed, arriveFromHistory]);

  // The assistant panel: its mode follows the window and a navigation closes it at overlay
  // and phone widths. Wired once the shell has drawn (the elements a modal panel makes
  // inert exist from then on).
  const shellDrawn = !!identity && !!whoami_;
  useEffect(() => {
    if (!shellDrawn) return;
    bootDock();
  }, [shellDrawn]);
  const dockMounted = useDock((s) => s.mounted);

  // Auth bootstrap on mount
  useEffect(() => {
    (async () => {
      // A sign-in link's token, taken first thing; the catch below reads it too.
      let link: ReturnType<typeof takeLinkToken> = null;
      // The token boot asks whoami about; the catch reads it too.
      let sent: string | null = null;
      // whoami's answer for a same-account link's token, which boot then does not ask again.
      let linkAnswer: WhoAmI | null = null;
      // whoami refused the link's token: the gate says so.
      let linkRefused = false;
      try {
        // A login link (federation redirect) carries the token in the #token= fragment: taken
        // and scrubbed before anything can fail. The return to the page its sign-in started on
        // is a chunk of its own, and boot goes on without it.
        link = takeLinkToken();
        const started = takeSignInStarted(link?.nonce ?? null);
        if (takeSsoAsk()) setSsoAsked(true);
        if (link) {
          // setToken strips whitespace; whoami is asked about the same token it stores.
          const token = link.token?.replace(/\s+/g, "") || null;
          link = { ...link, token };
          // A proxy or auth off: the page sends no token of its own, so a link's is dropped.
          if (token && (isProxyMode() || isAuthDisabled())) link = { ...link, token: null };
          // The sign-in this tab started (its nonce came back) skips the checks below.
          else if (token && !started) {
            // Asked about with its own header first; nothing is stored, nor any tab told, before.
            const answer = await whoamiWhenReady(token).catch(() => null);
            // Refused, expired or unanswered: dropped without asking.
            if (!answer?.authenticated) {
              linkRefused = answer?.authenticated === false;
              link = { ...link, token: null };
            }
            // Another account than the one held: the person confirms the one the server named.
            // Boot asks whoami again: the person may read the question longer than it lives.
            else if (!sameAccount(answer, storedToken())) {
              let ok: boolean;
              let held: string | null;
              // Another tab that stores a token while the screen is up changes whose account
              // a confirmation replaces: the question is put again, naming it. A cancel stands.
              do {
                held = storedToken();
                const ask = { subject: answer.subject ?? null, org: answer.org ?? null, held };
                ok = await new Promise<boolean>((resolve) => setLinkAsk({ ...ask, answer: resolve }));
              } while (ok && storedToken() !== held);
              setLinkAsk(null);
              if (!ok) link = { ...link, token: null };
            } else linkAnswer = answer;
          }
          if (link.token) setToken(link.token);
          try {
            (await import("./lib/linkToken")).returnToSignInStart(link.atRoot);
          } catch {
            /* the address stays where the token came back */
          }
        }

        // A link that names a collection as its namespace opens it in the Library instead.
        const initial = collectionLinkView(pathnameView());

        // Auth-disabled mode (LOOM_AUTH_REQUIRED=false): no TokenGate, and no whoami (it
        // answers unauthenticated without a token). The page acts as the server's single
        // user, the subject and org every no-token call acts as (`authOffWhoami`). Its
        // namespaces are the ones list_mine grants that user (the default's bootstrap
        // grant, and each namespace it registered or indexed): a link's or the saved pick
        // opens only when that list names it, so a stale pick (left by auth-on mode or an
        // earlier default) never points the page at a namespace with no registry row.
        // A token left from a sign-in while auth was on would make every call act as its
        // owner (the server honours a token it is sent), not as the single user the page
        // names: it is forgotten before any call, its session on the server left alone.
        if (isAuthDisabled()) {
          if (storedToken()) forgetToken();
          const w = authOffWhoami();
          const org = w.org ?? "";
          setAuthed(true);
          setWhoami(w);
          let mine: MyNamespaceEntry[] | null = null;
          try {
            mine = await sharedMine(org);
            useStore.getState().setMyNamespaces(mine);
            rememberKinds(mine);
          } catch {
            /* fail-quiet: the default namespace alone */
          } finally {
            useStore.setState({ membershipSettled: true });
          }
          const land = authOffLanding(
            linkedNamespace(),
            getSavedNamespace(),
            w.namespaces ?? [],
            mine,
            defaultNamespace(),
          );
          bootIdentity({ org, namespace: land.namespace, agent: "loom-ui" });
          bootView(initial ?? land.view ?? "memories");
          return;
        }

        // Everything that does not depend on whoami starts now — the membership read
        // keyed by the token's own org claim, and the chunk for the view the URL names.
        // whoami still decides the gate below; on a token the server rejects the early
        // read fails quietly and one chunk was fetched for nothing.
        preloadView(initial ?? "memories");
        const early = claimsFromToken(storedToken());
        // The waiting list as the membership read starts: its answer may predate a join,
        // withdraw or leave made meanwhile, in this tab or another.
        const earlyKey = early?.org ? pendingKey(early.subject ?? undefined, early.org) : null;
        const earlyWaiting = earlyKey ? readWaiting(earlyKey) : null;
        const earlyMine: Promise<MyNamespaceEntry[] | null> | null = early?.org
          ? sharedMine(early.org).catch(() => null)
          : null;

        sent = storedToken();
        const w = linkAnswer ?? (await whoamiWhenReady());
        // Another tab stored someone's token while whoami answered for this one: that
        // token decides, on a fresh boot.
        if (storedToken() && storedToken() !== sent) {
          reloadPage();
          return;
        }
        // A refused read (here or in another tab) dropped the token while whoami answered.
        const dropped = !!sent && !storedToken();
        if (!w.authenticated || dropped) {
          // A stored token the server no longer accepts is dead — drop it so the next
          // load doesn't retry it, and tell the gate why it is showing instead of a
          // silent first-visit card. A sign-out (here or in another tab) is a plain
          // sign-in. A refused sign-in link says so, and starts no sign-in by itself: it
          // may be the way in while the identity provider is down.
          const out = signedOut();
          const note = sessionEndedNote();
          if (((note || dropped) && !out) || hasToken() || linkRefused) {
            clearToken();
            useStore.getState().setGateReason(link?.token || linkRefused ? "refused" : note || lostReason(sent));
          }
          setAuthed(false);
          return;
        }
        sessionEndedNote();

        setAuthed(true);
        setWhoami(w);
        // Saved pick → the user's own namespace → first real claim → none. Access comes
        // from the JWT `namespaces` claim AND namespaces joined from Namespaces in your org
        // (loom.namespace_grants, not in the JWT), so list_mine is consulted too — else a
        // refresh flips joined-namespace users back. The claim's ORDER is never a
        // preference, and `*` is never a namespace name. A link's `?namespace=` comes
        // before the saved pick, for this tab only.
        const saved = getSavedNamespace();
        const linked = linkedNamespace();
        const claims = w.namespaces || [];
        const effectiveOrg = w.org || "dev";
        // The boot joins the membership read that started before whoami when the token's org
        // claim is the verified one. The list read beside it is this boot's where its key is the
        // one whoami gives; under another (a session whoami names no subject for) it is read now.
        const PENDING_KEY = pendingKey(w.subject, effectiveOrg);
        const joinsEarly = early?.org === effectiveOrg;
        const waitingBefore = earlyKey === PENDING_KEY ? earlyWaiting : readWaiting(PENDING_KEY);
        // A deep link whose namespace the token's own claims already settle paints its
        // shell and starts its reads now, before the membership list answers; the answer
        // below replaces the namespace only when it differs (a joined namespace the
        // claims do not carry). The bare root waits: its landing view depends on the kinds
        // only list_mine knows. So does a link to a namespace the claims do not name.
        const provisional = initial
          ? provisionalNamespace(initial, linked ?? saved, linked && !claims.includes(linked) ? [] : claims)
          : null;
        if (initial && provisional) {
          bootIdentity({ org: effectiveOrg, namespace: provisional, agent: "loom-ui" });
          bootView(initial);
        }
        let mine: MyNamespaceEntry[] = [];
        let membershipRead = false;
        try {
          // The one list_mine every asker joins — here the read that started before whoami.
          const joined = joinsEarly ? await earlyMine : null;
          mine = joined ?? (await sharedMine(effectiveOrg));
          membershipRead = true;
          useStore.getState().setMyNamespaces(mine); // roles for the admin gate
          rememberKinds(mine); // the next visit's deep link knows its kind
        } catch {
          /* fail-quiet: fall back to the JWT claim alone */
        } finally {
          useStore.setState({ membershipSettled: true });
        }
        // A link's namespace opens when the account can read it, and is never saved as the
        // pick. One it cannot read leaves the page on the namespace a visit without the
        // link opens, behind a page that says so (`ViewSwitch`). Every address the app writes
        // names its namespace, so a reload is a link too: when the membership read failed, the
        // saved pick still opens (the server answers every read), and any other link's page
        // says its access could not be checked.
        const known = useStore.getState().myNamespaces;
        let readable = linked !== null && (canReadNamespace(linked, claims, known) || (!known && linked === saved));
        // A platform admin's link no claim or active grant opens, and the saved pick the
        // landing rule would pass over behind no link or a denied one, read namespace.get
        // first (`reachAtBoot`). Loaded on demand, as `collectionPlaces` is: only such a boot
        // needs it, and a failed load leaves the link as the claims and grants decided.
        const savedUnreached =
          !!known &&
          !!saved &&
          !isCollectionName(saved) &&
          !reachableNamespaces(landableClaims(claims, known), known).has(saved);
        if (known && hasPlatformAdminClaim(w) && !readable && (linked !== null || savedUnreached)) {
          readable = await import("./lib/platformReach").then(
            (m) => m.reachAtBoot(effectiveOrg, linked, savedUnreached ? saved : null),
            () => false,
          );
        }
        // With the rows platform reach added: this boot's, or an earlier boot's whose
        // namespace.get has already answered.
        mine = useStore.getState().myNamespaces ?? mine;
        // A Library link to a collection is the collection's: one its namespace denies the
        // reader still opens, on the reader's own namespace, and the Library reads the
        // collection only if collection.list names it.
        const collectionLink = initial === "knowledge" && isCollectionName(urlParam("collection"));
        const denied = linked !== null && !readable && !collectionLink ? linked : null;
        const opened = readable ? linked : null;
        const pick = opened ?? saved;
        const reach = opened ? [opened] : membershipRead ? landableClaims(claims, mine) : claims;
        // URL routing: an explicit path (e.g. /memories) always wins — the landing rule decides a
        // view only for the bare root. A deep link keeps its view; its namespace is the
        // default-namespace chain's answer, else the first reachable namespace of the
        // kind the view needs (a code or QA one for Repositories, Graph, Settings,
        // Namespaces in your org and the admin views; nothing for a memory view, which renders
        // its own empty state — see `ViewSwitch`). No deep link is redirected to Setup.
        if (initial) {
          const ns = deepLinkNamespace(initial, pick, reach, mine);
          // An empty namespace is the honest "nothing selected" state; every
          // view's ScopeBadge names it. The provisional paint above usually already
          // holds this answer, and an equal identity keeps its object.
          bootIdentity({ org: effectiveOrg, namespace: ns ?? "", agent: "loom-ui" }, denied, opened);
          bootView(initial);
        } else {
          // The bare root: the default-namespace chain (saved pick → own memory namespace →
          // first memory claim) lands on Memories, where the first-run checklist sits. A saved
          // pick of a code or tracker namespace, or a token that reaches only code/tracker
          // namespaces, lands on Repositories with the picker on that namespace; one that
          // reaches only shared collections lands on the Library, and one that reaches nothing
          // else lands on Setup, whose notice says how to get in.
          let target = landingTarget(pick, reach, mine);
          if (target.view === "setup") {
            // Nothing but shared collections, maybe: `collection.list` decides, with the gate's
            // rules (`landingWithCollections`). Loaded on demand: in the shell it takes the index
            // chunk over its budget; a failed load lands on Setup.
            const setup = target;
            target = await import("./lib/collectionPlaces").then(
              (m) => m.landingWithCollections(effectiveOrg, mine),
              () => setup,
            );
          }
          bootIdentity({ org: effectiveOrg, namespace: target.namespace ?? "", agent: "loom-ui" }, denied, opened);
          bootView(target.view ?? "memories");
        }

        // A request gone from the waiting list since the last visit was decided, and the
        // membership list says what is left: no row after a rejected or withdrawn request that
        // had no grant beside it, the requester's own row after a rejected or withdrawn
        // elevation, and an admin's grant at the role asked for or more after an approval. An
        // admin's grant below it is an approval at a lower role, or a role an admin set while
        // the request waited before it was rejected or withdrawn: the line says only where the
        // person stands. Without that list, or with the waiting list unreadable, nothing is
        // decided, and the list is kept.
        const waitingNow = membershipRead ? readWaiting(PENDING_KEY) : null;
        if (waitingNow) {
          try {
            const { waiting, ended } = settleWaiting(waitingBefore, waitingNow, mine);
            // Written before the granters are read: a join, withdraw or leave made meanwhile
            // edits this list, and a later write would undo it.
            localStorage.setItem(PENDING_KEY, JSON.stringify(waiting));
            const me = w.subject || "";
            for (const { namespace: ns, asked } of ended) {
              const row = mine.find((m) => m.namespace === ns && m.status !== "pending" && !m.pending_role);
              // A token's claim, a row platform reach added (`reachedNamespaces`) and the
              // creator's grant a client token inherits (`inherited`) are no grant of its own.
              if (!row || row.role === "jwt" || row.inherited) continue;
              // The row's granter, which only grants.list names, on any page `allGrants` reads
              // (up to `GRANTS_READ` grants) and under any of the person's spellings, as the gate
              // matches them; unread, an approval is announced without it and a grant below the
              // request says nothing.
              const grants = await allGrants({ org: effectiveOrg, namespace: ns }).catch(() => null);
              const spellings = grants ? mySpellings(me, grants.rows) : [];
              const granter = grants?.rows.find((g) => namesMe(g, spellings))?.granted_by ?? "";
              if (spellings.includes(granter.toLowerCase())) continue;
              const word = (role: string) => roleWord(row.kind, role);
              if (RANK[row.role] >= RANK[asked as MinRole]) {
                toast(
                  granter
                    ? `${granter} approved your ${word(asked)} request on ${ns}`
                    : `Your ${word(asked)} request on ${ns} was approved`,
                  "ok",
                );
              } else if (granter) {
                toast(
                  `Your ${word(asked)} request on ${ns} is no longer waiting: you're a ${word(row.role)} there`,
                  "info",
                );
              }
            }
          } catch {
            /* notification check is best-effort */
          }
        }
      } catch (e) {
        // Still unavailable after whoami's retries: the toast says so, and the token stays
        // for the next load. A sign-in link refused on the way says so and leaves no note,
        // so the next load does not start a sign-in by itself (the link may be the way in).
        // A token refused on the way (the early read) says so on the gate, as the try would.
        // Only a token this boot itself lost: an earlier load's note alone (a Reload while
        // the server is away) starts no sign-in by itself.
        const note = sessionEndedNote();
        if (!storedToken() && (link?.token || linkRefused || (note && !signedOut() && sent)))
          useStore.getState().setGateReason(link?.token || linkRefused ? "refused" : note);
        toastError("Auth bootstrap failed", e, { read: true });
        setAuthed(false);
      }
    })();
    // Auth bootstrap runs once per page load; later store changes must not re-run it.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  if (linkAsk) {
    return (
      <Suspense fallback={null}>
        <LinkTokenConfirm
          subject={linkAsk.subject}
          org={linkAsk.org}
          current={claimsFromToken(linkAsk.held)}
          onConfirm={() => linkAsk.answer(true)}
          onCancel={() => linkAsk.answer(false)}
        />
      </Suspense>
    );
  }
  // Unauthed → token gate
  if (!authed && !isProxyMode()) {
    return (
      <>
        <Suspense fallback={null}>
          <TokenGate onLogin={() => location.reload()} reason={gateReason} ssoAsked={ssoAsked} />
        </Suspense>
        <ToastViewport />
        <Suspense fallback={null}>
          <ConfirmViewport />
        </Suspense>
      </>
    );
  }
  if (!authed || !identity || !whoami_) {
    return (
      <main className="min-h-screen grid place-items-center text-sm text-text-muted" aria-busy={authed || undefined}>
        <h1 className="sr-only">Loom</h1>
        {authed ? <Loading label="Loading Loom" /> : "Proxy auth failed — check your gateway session."}
      </main>
    );
  }

  return (
    <div className="workspace-shell flex flex-col bg-bg text-text">
      <a href="#main" data-dock-inert="" className={SKIP}>
        Skip to main content
      </a>
      <button type="button" data-dock-inert="" className={SKIP} onClick={openAssistantSoon}>
        Go to Ask AI
      </button>
      {/* `data-dock-inert`: what a modal assistant panel makes inert (lib/assistantDock.ts);
          the wrappers are `display: contents`, so the layout is the children's. */}
      <div className="flex flex-1 min-h-0">
        <div className="contents" data-dock-inert="">
          <Sidebar />
        </div>
        <div className="flex-1 flex flex-col min-w-0">
          <div className="contents" data-dock-inert="">
            <ReloadBar />
            <Header />
          </div>
          <div className="flex flex-1 min-h-0">
            {/* `relative`: a visually hidden (absolute) label inside a scrolled row is placed
              against main, so it can never stretch the page past the viewport. `isolate`
              keeps the page's own z-indexes under the assistant panel's layer. */}
            <main
              id="main"
              tabIndex={-1}
              data-dock-inert=""
              className="relative isolate flex-1 min-w-0 overflow-y-auto"
              ref={mainRef}
            >
              <Suspense fallback={null}>
                <ProblemsBanner />
              </Suspense>
              <PendingRequestBanner />
              {/* In-app navigation fades in. The first view paints immediately.
                The no-access page has its own key so leaving it mounts the view afresh. `h-full`
                gives a view that wants the page's height (the Explorer's
                three panes) something to resolve against;
                taller views overflow it and scroll <main> as before. */}
              <div key={denied ? "no-access" : view} className={navSeq > 0 ? "animate-view-in h-full" : "h-full"}>
                {/* Delayed, so a chunk that arrives quickly never flashes a loader. */}
                <Suspense
                  fallback={
                    <LoadingSkeleton label="Loading page" className="p-6">
                      <SkeletonCard />
                    </LoadingSkeleton>
                  }
                >
                  <ViewSwitch view={view} />
                </Suspense>
              </div>
            </main>
            {dockMounted && (
              <Suspense fallback={null}>
                <AssistantPanel />
              </Suspense>
            )}
          </div>
          <div className="contents" data-dock-inert="">
            <MobileNav />
          </div>
        </div>
      </div>
      {/* Where a navigation went, said once (lib/place.ts `announce`). */}
      <p id="loom-nav-status" role="status" className="sr-only" />
      {/* The assistant's own announcements: an answer started, ended, is ready. Outside the
          panel and its chunk, so it is live from the first paint and never inert. */}
      <p id="loom-assistant-status" role="status" aria-live="polite" aria-atomic="true" className="sr-only" />

      {inspecting && inspectedKey && inspectorIdentity && (
        <Suspense fallback={null}>
          <MemoryInspector
            identity={inspectorIdentity}
            verifyWriter={inspectedScope?.exact}
            memoryKey={inspectedKey}
            onClose={() => inspect(null)}
            onChanged={() => useStore.getState().bumpMemoriesVersion()}
          />
        </Suspense>
      )}

      {/* Mounted only while open, so its chunk
          loads on the first open, not with the shell. */}
      {inspectedProfileLabel && (
        <Suspense fallback={null}>
          <ProfileSectionDialog />
        </Suspense>
      )}
      <NetworkProgress />
      <ToastViewport
        pinned={
          sessionExpired ? (
            <Suspense fallback={null}>
              <SessionExpiredBar />
            </Suspense>
          ) : null
        }
      />
      <Suspense fallback={null}>
        <ConfirmViewport />
      </Suspense>
    </div>
  );
}

export function ViewSwitch({ view }: { view: ReturnType<typeof useStore.getState>["view"] }) {
  const namespace = useStore((s) => s.identity?.namespace ?? "");
  const mine = useStore((s) => s.myNamespaces);
  const denied = useStore((s) => s.deniedNamespace);
  // A link to a namespace the account cannot read shows that, never the view: on the
  // namespace under it the view would read data the link did not ask for.
  if (denied && view !== "connected-accounts" && view !== "worker-connect")
    return <NamespaceNoAccess namespace={denied} />;
  // A view that reads the memory plane never mounts on a code or tracker namespace, or on
  // no namespace — it would fire memory.* reads the token cannot make against a namespace
  // that holds no memories. One empty state, one place, says what the namespace is and
  // where its data lives.
  // The Library still mounts: on such a namespace it reads only the collections it lists.
  // Memories mounts on a code namespace too: it shows a repository's trunk for its review and
  // decides itself (`Recent`), so the shell makes no code.repos read.
  if (
    needsMemoryNamespace(view) &&
    view !== "knowledge" &&
    !isMemoryNamespace(namespace, mine) &&
    !(view === "memories" && kindOf(namespace, mine) === "code")
  )
    return <MemoryScopeMissing view={view} />;
  // A view that reads only the picked namespace, of any kind, has nothing to ask without one:
  // each of its ops requires a namespace, and a blank one is refused.
  if (!namespace && needsNamespace(view)) return <MemoryScopeMissing view={view} />;
  switch (view) {
    case "memories":
      return <Recent />;
    case "recall":
      return <RecallLab />;
    case "copy-rules":
      return <CopyRules />;
    case "profile":
      return <Profile />;
    case "knowledge":
      return <Documents />; // file unchanged, just relabelled
    case "skills":
      return <Skills />;
    case "sharing":
      return <Sharing />;
    case "sessions":
      return <Conversations />; // file unchanged, just relabelled
    case "runs":
      return <Runs />;
    case "graph":
      return <GraphExplorer />;
    case "browse":
      return <Browse />;
    case "code":
      return <CodeView />;
    case "setup":
      return <Setup />;
    case "connected-accounts":
      return <ConnectedAccounts />;
    case "worker-connect":
      return <WorkerConnectCallback />;
    case "tasks":
      return <Tasks />; // task inbox board
    case "admin:review_queue":
      return <ReviewQueue />; // Conflicts + Learnings merged
    case "admin:health":
      return <Health />;
    case "admin:guardrails":
      return <Blacklist />; // file unchanged, just relabelled
    case "admin:policies":
      return <Policies />; // history-policy rules
    case "admin:suites":
      return <Suites />;
    case "admin:legal_holds":
      return <LegalHolds />;
    case "admin:activity":
      return <Audit />; // file unchanged, just relabelled
    case "admin:usage":
      return <Spending />; // file unchanged, just relabelled
    case "admin:agents":
      return <Agents />;
    case "admin:users":
      return <AdminUsersView />;
    case "admin:orgs":
      return <Orgs />;
    case "admin:settings":
      return <DeploymentSettings />;
    case "admin:transfers":
      return <Transfers />;
    default:
      return <Recent />;
  }
}
