import type { MyNamespaceEntry, WhoAmI } from "../api";

/**
 * Who may see admin surfaces.
 *
 * Different questions, because the server answers them differently. Each
 * admin surface uses the one its op is gated on, not a local copy:
 *
 * - `hasAdminClaim`: the flat roles the server counts reach ADMIN, the flat role a
 *   registry op's gate counts (`server/auth/authz.py::check_authorized`). It opens
 *   no `/v1/admin/*` route: those want ORG_ADMIN or PLATFORM_ADMIN.
 * - `hasOrgAdminClaim`: the flat roles the server counts reach ORG_ADMIN. The org-wide ops gate
 *   here: `admin.users`, `ops.health` and `claim_release` require ORG_ADMIN
 *   (hierarchical, so PLATFORM_ADMIN too), as does `org_admin_router` in
 *   `server/insights/app/admin_routes.py`, and `resolve_org_scope` widens
 *   `audit.list` / `cost.summary` to the whole org only at ORG_ADMIN. An ADMIN
 *   claim does not reach it.
 * - `hasPlatformAdminClaim`: the flat roles the server counts hold PLATFORM_ADMIN, the gate on the
 *   deployment-wide `/v1/admin/*` routes (`admin_routes.py::require_admin`:
 *   `workers.status`, `settings.*`; `/v1/admin/models`).
 * - `canAdministerOrgs`: that, on a server with auth on, the gate on the org ops.
 * - `canChangeOrgAdmins`: who makes and removes an org's org admins: a platform admin, or an
 *   org admin of that org (`server/identity/app/org_admin_changes.py`).
 * - `adminRoleLabel`: the role the account menu names, "Platform admin" or "Org admin".
 * - `isNamespaceAdmin`: the caller is admin on the current namespace — an
 *   admin claim, or an active `admin` grant row from `namespace.list_mine`.
 *   Registry ops gate on the grant, so a password-login user whose token
 *   carries WRITER but who owns the namespace is still its admin.
 *   `holdsAdminGrant` is the same rule for a screen that read the namespace's
 *   own grant list (`grants.list`) rather than `namespace.list_mine`.
 * - `canUpdateNamespace` and the restricted gate's misses live in `lib/namespaceUpdate.ts`.
 *
 * An `org_admin` claim administers every standard namespace of its org
 * (`server/auth/authz.py::org_reach`); a restricted namespace keeps its own gate
 * (`restrictedMisses` in `lib/namespaceUpdate.ts`), and a repository its maintainers.
 *
 * Each claim check reads the roles the server counts (`wieldedRoles`), not the roles as
 * minted: a `platform_admin` the token does not wield (a scoped or delegated token, or
 * one from a third-party client's sign-in) counts as `writer`, so it opens no surface
 * above that.
 *
 * `LOOM_AUTH_REQUIRED=false` (whoami says `authenticated: false` for the
 * server's single user, `authOffWhoami`) means the operator is the user: admin.
 * `mine === null` means the grants read failed or hasn't happened; that is
 * "unknown", not "no access", so the drawer stays as it was rather than
 * vanishing on a transient failure.
 */

const WRITER_CLAIMS = new Set(["writer", "admin", "org_admin", "platform_admin"]);
const ADMIN_CLAIMS = new Set(["admin", "org_admin", "platform_admin"]);
const ORG_ADMIN_CLAIMS = new Set(["org_admin", "platform_admin"]);
const PLATFORM_ADMIN_CLAIMS = new Set(["platform_admin"]);

/** The roles every server check counts: whoami's `wielded_roles`, the minted `roles` with a
 *  `platform_admin` the token does not wield counted as `writer`
 *  (`AuthorizationClaims.wielded_roles`). An older replica answers without the field, and
 *  then the minted `roles` decide, as that replica's own dashboard reads them: the server
 *  still checks every call, so this only chooses what is offered. */
export function wieldedRoles(whoami: Pick<WhoAmI, "roles" | "wielded_roles">): string[] {
  return whoami.wielded_roles ?? whoami.roles ?? [];
}

function claimIn(whoami: WhoAmI | null, claims: ReadonlySet<string>): boolean {
  if (!whoami) return false;
  if (!whoami.authenticated) return true;
  return wieldedRoles(whoami).some((r) => claims.has(r.toLowerCase()));
}

/** The flat claim reaches WRITER: what an op authorized for the org (`skip_namespace_authz`)
 *  at WRITER checks before its handler reads any grant. */
export function hasWriterClaim(whoami: WhoAmI | null): boolean {
  return claimIn(whoami, WRITER_CLAIMS);
}

export function hasAdminClaim(whoami: WhoAmI | null): boolean {
  return claimIn(whoami, ADMIN_CLAIMS);
}

export function hasOrgAdminClaim(whoami: WhoAmI | null): boolean {
  return claimIn(whoami, ORG_ADMIN_CLAIMS);
}

export function hasPlatformAdminClaim(whoami: WhoAmI | null): boolean {
  return claimIn(whoami, PLATFORM_ADMIN_CLAIMS);
}

/** A platform admin on a server with auth on: the org ops (`org.*`) refuse every caller
 *  with auth off, where whoami answers for the server's single user. */
export function canAdministerOrgs(whoami: WhoAmI | null): boolean {
  return !!whoami?.authenticated && hasPlatformAdminClaim(whoami);
}

/** A platform admin, or an org admin of `org`, on a server with auth on. */
export function canChangeOrgAdmins(whoami: WhoAmI | null, org: string): boolean {
  return canAdministerOrgs(whoami) || (!!whoami?.authenticated && whoami.org === org && hasOrgAdminClaim(whoami));
}

/** The admin role a signed-in token wields, as the account menu names it. */
export function adminRoleLabel(whoami: WhoAmI | null): "Platform admin" | "Org admin" | null {
  if (!whoami?.authenticated) return null;
  if (hasPlatformAdminClaim(whoami)) return "Platform admin";
  return hasOrgAdminClaim(whoami) ? "Org admin" : null;
}

export function holdsAdminGrant(
  whoami: WhoAmI | null,
  grant: { role: string; status?: "active" | "pending" } | undefined,
): boolean {
  if (hasAdminClaim(whoami)) return true;
  return grant?.role === "admin" && grant.status !== "pending";
}

export function isNamespaceAdmin(whoami: WhoAmI | null, mine: MyNamespaceEntry[] | null, namespace: string): boolean {
  if (hasAdminClaim(whoami)) return true;
  if (!whoami) return false;
  if (mine === null) return true;
  return holdsAdminGrant(
    whoami,
    mine.find((m) => m.namespace === namespace),
  );
}
