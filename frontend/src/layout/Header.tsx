import { Suspense, lazy, useEffect, useRef, useState, type ReactElement, type ReactNode } from "react";
import { Avatar } from "@clickhouse/click-ui/Avatar";
import { Button } from "@clickhouse/click-ui/Button";
import { Dropdown } from "@clickhouse/click-ui/Dropdown";
import { Icon, type IconName } from "@clickhouse/click-ui/Icon";
import { SearchField } from "@clickhouse/click-ui/SearchField";
import { useStore } from "../lib/state";
import { isAuthDisabled, isProxyMode, signOut } from "../api";
import { toast } from "../components/Toast";
import { NamespacePicker as RichNamespacePicker } from "../components/NamespacePicker";
// The shell evaluates what it shows. The two dialogs open on a click and the search box's
// 14 kB body renders on a keystroke; loaded statically they would be a fifth of the index
// chunk, evaluated on every page's boot (the dialogs are also mounted only while open).
// They load when first opened; the search body is fetched on idle after first paint, or
// on the first focus.
const AddMemoryDialog = lazy(() => import("../flows/AddMemoryDialog").then((m) => ({ default: m.AddMemoryDialog })));
const AddDocumentDialog = lazy(() =>
  import("../flows/AddDocumentDialog").then((m) => ({ default: m.AddDocumentDialog })),
);
const loadHeaderSearch = () => import("../components/HeaderSearch");
const HeaderSearch = lazy(() => loadHeaderSearch().then((m) => ({ default: m.HeaderSearch })));
import { PendingApprovalsBell } from "../components/PendingApprovalsBell";
import { TaskInboxBell } from "../components/TaskInboxBell";
import { IconButton } from "../components/IconButton";
import { Unavailable } from "../components/ui";
import { Tip } from "../components/ui/Tooltip";
import { useMedia } from "../lib/useMedia";
import { adminRoleLabel } from "../lib/role";
import { NO_NAMESPACE_PICKED, canWrite, needsRole, useNamespaceRole } from "../lib/namespaceRole";
import { isMemoryNamespace } from "../lib/namespace";
import { MenuTrigger } from "../components/ui/Menu";
import { forgetAssistantConversations } from "../lib/assistantStorage";
import { openNewDialog, useNewDialogs } from "../lib/newDialogs";
import { useDock } from "../lib/assistantDock";
import { ASK_PLACEHOLDER, SEARCH_PLACEHOLDER, offersAsk } from "../lib/searchAsk";
import { AssistantLauncher } from "./AssistantLauncher";

/**
 * Header — top chrome of every page.
 *
 * The "New" and account menus are Click UI `Dropdown` menus (Radix menu semantics):
 * click, Enter or Space opens; arrow keys move between items; Escape closes and returns
 * focus to the trigger.
 *
 * Below `md` the search input leaves the first row: a search button reveals it on its own
 * full-width row and the action cluster wraps instead of overlapping, so at 390 px the
 * search and the actions never overlap. Ask AI follows the search field at every width, its
 * word shown from xl: on a phone it leads the action cluster in the first row
 * (layout/AssistantLauncher.tsx). "New" shows its word from lg and below it its icon with a
 * tooltip; below md it is in the More sheet instead (layout/MobileMore.tsx), whose dialogs
 * the header still mounts. It is disabled with a tooltip when the caller's role on the
 * namespace is viewer, or when no namespace is picked, and not drawn on a code or tracker
 * namespace.
 */
export function Header() {
  const whoami = useStore((s) => s.whoami);
  const identity = useStore((s) => s.identity);
  const newWorded = useMedia(NEW_WORD_QUERY);
  // Below md New is in the More sheet (layout/MobileMore.tsx): the top bar keeps one row.
  const newShown = useMedia(MD_QUERY);
  const addMemOpen = useNewDialogs((s) => s.memory);
  const addDocOpen = useNewDialogs((s) => s.document);
  const setAddMemOpen = (memory: boolean) => useNewDialogs.setState({ memory });
  const setAddDocOpen = (document: boolean) => useNewDialogs.setState({ document });
  const libraryElsewhere = useStore((s) => s.libraryElsewhere);
  // The dialog adds to the header's namespace: it belongs to a page showing that, and a
  // Back to a collection closes it, as the Library's own dialogs close.
  useEffect(() => {
    if (libraryElsewhere) useNewDialogs.setState({ document: false });
  }, [libraryElsewhere]);
  // Both dialogs add to the picked namespace, and only a memory namespace takes them: no code
  // or tracker namespace takes a memory from the dashboard, a repository adds its documents
  // from its card, and a tracker namespace holds none. New is not drawn on one; a Back to
  // one, or to no pick, closes them.
  const myNamespaces = useStore((s) => s.myNamespaces);
  const namespace = identity?.namespace;
  const takesNew = isMemoryNamespace(namespace ?? "", myNamespaces);
  useEffect(() => {
    if (!takesNew) useNewDialogs.setState({ memory: false, document: false });
  }, [takesNew]);
  const [mobileSearch, setMobileSearch] = useState(false);
  const role = useNamespaceRole(identity?.namespace);
  // New adds to the picked namespace: with none picked there is nowhere to add.
  const newReason = !identity?.namespace
    ? NO_NAMESPACE_PICKED
    : canWrite(role)
      ? null
      : needsRole("writer", identity.namespace);

  const authOff = isAuthDisabled();
  // With auth off nobody signs in: the page acts as the server's single user.
  const who = authOff ? "Sign-in is off. Acting as" : "Signed in as";
  const adminRole = authOff ? null : adminRoleLabel(whoami);

  const onLogout = () => {
    const out = signOut();
    // The assistant's conversations saved in this browser go with the session.
    if (out) forgetAssistantConversations();
    toast(out ? "Signed out" : "Another account is signed in here", "info");
    setTimeout(() => location.reload(), 300);
  };

  return (
    <header className="workspace-header min-h-14 border-b border-border flex flex-wrap md:flex-nowrap items-center gap-x-2 gap-y-1.5 md:gap-3 px-3 py-2 md:px-5 md:py-0 shrink-0">
      {/* Left cluster — namespace context. Capped so a long namespace truncates
          instead of squeezing the search. */}
      {/* On a phone it takes the room the actions leave (a basis of 0, so the row never
          wraps for it) and pushes them to the right. */}
      <div className="min-w-0 max-md:grow max-md:basis-0 md:shrink md:min-w-24 md:max-w-[min(320px,24vw)]">
        <RichNamespacePicker />
      </div>

      {/* Vertical separator between context and search to make the
          two regions feel distinct without a heavy border. */}
      <div className="hidden md:block h-6 w-px bg-border shrink-0" aria-hidden />

      {/* Center cluster — search grows to fill available space but
          caps so the right cluster stays anchored at the edge on wide
          screens. On phones it is the last child and takes a full row of
          its own, shown only after the search button reveals it. */}
      <div
        id="header-search"
        className={`min-w-0 order-last basis-full md:order-none md:basis-auto md:flex-1 md:min-w-18 lg:min-w-40 md:max-w-[680px] ${mobileSearch ? "" : "hidden md:block"}`}
      >
        <DeferredHeaderSearch autoFocus={mobileSearch} />
      </div>
      {/* Next to the search in the tab order at every width; on a phone, where the search
          takes its own row, the first of the actions in the top row. */}
      <div className="max-md:order-1 shrink-0">
        <AssistantLauncher />
      </div>
      {/* Right cluster — primary action + user. Height-aligned at 32px to
          match the search bar and namespace picker. On a phone the buttons are icons
          (44 px under a coarse pointer, 4 px apart) and, with New in the More sheet, fit
          one row with Ask AI from 360 px; the cluster never grows past the header, so a
          narrower window wraps it. */}
      <div className="max-md:order-1 md:ml-auto flex flex-wrap items-center justify-end gap-1 md:gap-3 shrink-0 max-w-full">
        <IconButton
          icon="search"
          label="Search"
          onClick={() => setMobileSearch((v) => !v)}
          aria-expanded={mobileSearch}
          aria-controls="header-search"
          className="md:hidden"
        />

        {identity &&
          newShown &&
          (takesNew || !namespace) &&
          (newReason ? (
            <DisabledNew reason={newReason} />
          ) : (
            <Menu
              label="New"
              // Icon-only below lg: the tooltip names it there, as every icon button's does.
              tip={newWorded ? undefined : "New"}
              trigger={
                <Button type="secondary" htmlType="button" iconLeft="plus" aria-label="New">
                  <NewLabel />
                </Button>
              }
            >
              <Dropdown.Item onSelect={() => openNewDialog("memory")}>
                <ItemLabel icon="sparkle">Memory</ItemLabel>
              </Dropdown.Item>
              {/* New adds to the header's namespace; while the Library shows a collection,
                  its own Add document is the one that adds there. */}
              {!libraryElsewhere && (
                <Dropdown.Item onSelect={() => openNewDialog("document")}>
                  <ItemLabel icon="document">Document</ItemLabel>
                </Dropdown.Item>
              )}
            </Menu>
          ))}

        {/* A dialog is mounted while it is open. Mounted closed, its hooks and
            element tree would run on every page's boot — about 42 ms of main
            thread at 4x CPU for nothing on the screen. Each adds to the picked namespace,
            so with none picked neither mounts. */}
        {identity?.namespace && addMemOpen && (
          <Suspense fallback={null}>
            <AddMemoryDialog
              open={addMemOpen}
              onOpenChange={setAddMemOpen}
              identity={identity}
              onAdded={() => useStore.getState().bumpMemoriesVersion()}
            />
          </Suspense>
        )}
        {identity?.namespace && addDocOpen && (
          <Suspense fallback={null}>
            <AddDocumentDialog
              open={addDocOpen}
              onOpenChange={setAddDocOpen}
              identity={{ org: identity.org, namespace: identity.namespace }}
              onAdded={() => useStore.getState().bumpMemoriesVersion()}
            />
          </Suspense>
        )}

        {/* Pending-approvals bell: surfaces grant requests on
            namespaces the user is admin of. Counts updated every 30s. */}
        <PendingApprovalsBell />
        {/* Task inbox bell: review items and blocked tasks in
            this namespace's inboxes. One task.counts call per two minutes. */}
        <TaskInboxBell />

        {whoami && (
          <Menu
            label={`${who} ${whoami.subject}, org ${whoami.org}${adminRole ? `, ${adminRole}` : ""}`}
            trigger={
              <button
                type="button"
                aria-label={`Account: ${whoami.subject}`}
                className="inline-flex items-center gap-2 h-8 pl-1 pr-2 rounded-sm hover:bg-surface-2 data-[state=open]:bg-surface-2 transition-colors"
              >
                <Avatar text={(whoami.subject || "?").charAt(0)} aria-hidden="true" />
                <span className="hidden xl:grid min-w-0 max-w-32 text-left" aria-hidden="true">
                  <span className="truncate text-xs font-medium text-text">{whoami.subject}</span>
                  <span className="truncate text-xs text-text-muted">{whoami.org}</span>
                </span>
              </button>
            }
          >
            {/* No menu item, so a screen reader in the menu never reads it: the menu's name says it. */}
            <Dropdown.Group aria-hidden="true">
              <div className="px-4 py-2">
                <div className="text-xs text-text-muted">{who}</div>
                <div className="text-sm font-medium text-text truncate">{whoami.subject}</div>
                <div className="text-xs text-text-muted mt-0.5 truncate">{whoami.org}</div>
                {adminRole && <div className="text-xs font-medium text-text mt-0.5">{adminRole}</div>}
              </div>
            </Dropdown.Group>
            <Dropdown.Item onSelect={() => useStore.getState().setView("setup")}>
              <ItemLabel icon="gear">Settings</ItemLabel>
            </Dropdown.Item>
            {/* With auth off there is no session to end: boot signed out any stored token. */}
            {!isProxyMode() && !authOff && (
              <Dropdown.Item onSelect={onLogout}>
                <ItemLabel icon="slide-out">Sign out</ItemLabel>
              </Dropdown.Item>
            )}
          </Menu>
        )}
      </div>
    </header>
  );
}

/** A header menu: the trigger button and its labelled items. */
function Menu({
  label,
  trigger,
  tip,
  children,
}: {
  label: string;
  trigger: ReactElement;
  /** A tooltip for a trigger that shows no word. */
  tip?: string;
  children: ReactNode;
}) {
  return (
    <Dropdown modal={false}>
      {/* One tree with or without a tip, so a change of width keeps the trigger (and its
          focus); MenuTrigger keeps its own open state under the tooltip's. The tip only
          names a trigger that shows no word: it is not read again. */}
      <Tip content={tip ?? label} disabled={!tip} describes={false}>
        <MenuTrigger>{trigger}</MenuTrigger>
      </Tip>
      {/* Radix names the menu after its trigger with aria-labelledby, which outranks
          aria-label; dropping it lets the label name the menu. */}
      <Dropdown.Content align="end" aria-label={label} aria-labelledby={undefined}>
        {children}
      </Dropdown.Content>
    </Dropdown>
  );
}

/** A menu item's icon and label. Not Dropdown.Item's `icon`: Click UI names that svg
 *  after the icon ("sparkle Memory"), so the item's spoken name would carry it. */
function ItemLabel({ icon, children }: { icon: IconName; children: ReactNode }) {
  return (
    <span className="inline-flex items-center gap-2">
      <Icon name={icon} size="sm" aria-hidden="true" />
      {children}
    </span>
  );
}

/** "New" for a read-only role, or with no namespace picked: unavailable, with the reason. */
function DisabledNew({ reason }: { reason: string }) {
  return (
    <Unavailable reason={reason}>
      <Button type="secondary" htmlType="button" iconLeft="plus" aria-label="New">
        <NewLabel />
      </Button>
    </Unavailable>
  );
}

/** Tailwind's `md`, from which New is in the header. */
const MD_QUERY = "(min-width: 768px)";

/** Tailwind's `lg`, from which New shows its word. */
const NEW_WORD_QUERY = "(min-width: 1024px)";

/** New's word, shown from lg: below it the header's search needs the room, and the button
 *  is its icon, named by `aria-label`. */
function NewLabel() {
  return (
    <span className="hidden lg:inline" aria-hidden="true">
      New
    </span>
  );
}

/** The same input in the same place, before the search body has loaded (HeaderSearch
 *  draws the same SearchField): it takes focus and keystrokes, kept as the draft the real
 *  box mounts with. */
function SearchPlaceholder({ draft, onDraft, focus }: { draft: string; onDraft: (v: string) => void; focus: boolean }) {
  const ref = useRef<HTMLInputElement | null>(null);
  useEffect(() => {
    if (focus) ref.current?.focus();
  }, [focus]);
  const namespace = useStore((s) => s.identity?.namespace ?? "");
  const mine = useStore((s) => s.myNamespaces);
  const reason = useDock((s) => s.reason);
  const asks = offersAsk(reason, namespace, mine);
  return (
    <div className="relative w-full">
      <SearchField
        ref={ref}
        aria-label="Search Loom"
        placeholder={asks ? ASK_PLACEHOLDER : SEARCH_PLACEHOLDER}
        value={draft}
        onChange={(v) => onDraft(v)}
      />
    </div>
  );
}

/** The search box's input is on the screen at boot; its body (state, reads, the result
 *  panel — 14 kB, a tenth of the index chunk) loads on idle after first paint, or at once
 *  on the first focus or keystroke, and mounts with the focus and draft the person
 *  gave the placeholder. */
function DeferredHeaderSearch({ autoFocus }: { autoFocus: boolean }) {
  const [ready, setReady] = useState(autoFocus);
  const [wantFocus, setWantFocus] = useState(autoFocus);
  const [draft, setDraft] = useState("");
  useEffect(() => {
    if (autoFocus) {
      setWantFocus(true);
      setReady(true);
    }
  }, [autoFocus]);
  useEffect(() => {
    if (ready) return;
    let timer: ReturnType<typeof setTimeout> | null = null;
    let idle: number | null = null;
    const go = () => {
      void loadHeaderSearch().then(() => setReady(true));
    };
    // lib.dom declares it, but Safari and jsdom still lack it.
    if (typeof window.requestIdleCallback === "function") idle = window.requestIdleCallback(go, { timeout: 1500 });
    else timer = setTimeout(go, 400);
    return () => {
      if (timer) clearTimeout(timer);
      if (idle !== null && typeof window.cancelIdleCallback === "function") window.cancelIdleCallback(idle);
    };
  }, [ready]);
  // The real box takes the focus only if the placeholder still holds it when it arrives: a
  // keyboard user who tabbed on while it loaded keeps the focus where they put it.
  const placeholder = (
    <div
      onFocusCapture={() => {
        setWantFocus(true);
        setReady(true);
      }}
      onBlurCapture={(e) => {
        if (!e.currentTarget.contains(e.relatedTarget as Node | null)) setWantFocus(false);
      }}
    >
      <SearchPlaceholder
        draft={draft}
        focus={wantFocus}
        onDraft={(v) => {
          setDraft(v);
          setWantFocus(true);
          setReady(true);
        }}
      />
    </div>
  );
  if (!ready) return placeholder;
  return (
    <Suspense fallback={placeholder}>
      <HeaderSearch autoFocus={autoFocus || wantFocus} initialQuery={draft} />
    </Suspense>
  );
}
