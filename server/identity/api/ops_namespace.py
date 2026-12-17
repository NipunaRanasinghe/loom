"""The `namespace` operations the registry serves — first-class metadata for
tenant namespaces. Wire models are in models.py; handlers in
server/identity/app/namespace*.py."""

from __future__ import annotations

from server.identity.api.models import (
    NamespaceBrowseInput,
    NamespaceBrowseOutput,
    NamespaceCancelRequestInput,
    NamespaceCancelRequestOutput,
    NamespaceDeleteInput,
    NamespaceDeleteOutput,
    NamespaceGetInput,
    NamespaceGetOutput,
    NamespaceHistoryCoverageInput,
    NamespaceHistoryCoverageOutput,
    NamespaceJoinInput,
    NamespaceJoinOutput,
    NamespaceLeaveInput,
    NamespaceLeaveOutput,
    NamespaceListInput,
    NamespaceListMineInput,
    NamespaceListMineOutput,
    NamespaceListOutput,
    NamespaceMarkSeenInput,
    NamespaceMarkSeenOutput,
    NamespaceRegisterInput,
    NamespaceRegisterOutput,
    NamespaceRestoreInput,
    NamespaceRestoreOutput,
    NamespaceRollbackInput,
    NamespaceRollbackOutput,
    NamespaceSnapshotInput,
    NamespaceSnapshotOutput,
)
from server.identity.api.models_findings_history import (
    NamespaceFindingsHistoryInput,
    NamespaceFindingsHistoryOutput,
)
from server.identity.api.models_inventory import (
    NamespaceInventoryInput,
    NamespaceInventoryOutput,
)
from server.identity.api.models_namespace_catalog import (
    NamespaceAuditInput,
    NamespaceAuditOutput,
    NamespaceListCategoriesInput,
    NamespaceListCategoriesOutput,
    NamespaceListOntologyInput,
    NamespaceListOntologyOutput,
    NamespaceRegisterCategoryInput,
    NamespaceRegisterCategoryOutput,
    NamespaceRegisterOntologyInput,
    NamespaceRegisterOntologyOutput,
    NamespaceSearchCategoriesInput,
    NamespaceSearchCategoriesOutput,
    NamespaceSummaryInput,
    NamespaceSummaryOutput,
    NamespaceTaxonomyInput,
    NamespaceTaxonomyOutput,
    NamespaceValidateInput,
    NamespaceValidateOutput,
)
from server.identity.api.models_namespace_guide import (
    NamespaceGuideGetInput,
    NamespaceGuideGetOutput,
    NamespaceGuideHistoryInput,
    NamespaceGuideHistoryOutput,
    NamespaceGuideSetInput,
    NamespaceGuideSetOutput,
)
from server.identity.api.models_namespace_tune import (
    NamespaceTuneApplyInput,
    NamespaceTuneApplyOutput,
    NamespaceTuneInput,
    NamespaceTuneOutput,
)
from server.identity.api.models_worklist import NamespaceWorklistInput, NamespaceWorklistOutput
from server.identity.app.namespace import (
    handle_namespace_browse,
    handle_namespace_delete,
    handle_namespace_get,
    handle_namespace_list,
    handle_namespace_register,
)
from server.identity.app.namespace_audit import handle_namespace_audit
from server.identity.app.namespace_catalog import (
    handle_namespace_list_categories,
    handle_namespace_register_category,
    handle_namespace_search_categories,
    handle_namespace_taxonomy,
)
from server.identity.app.namespace_findings_history import handle_namespace_findings_history
from server.identity.app.namespace_guide import (
    guide_audit_subject,
    handle_namespace_guide_get,
    handle_namespace_guide_history,
    handle_namespace_guide_set,
)
from server.identity.app.namespace_history_coverage import (
    handle_namespace_history_coverage,
)
from server.identity.app.namespace_inventory import handle_namespace_inventory
from server.identity.app.namespace_membership import (
    handle_namespace_cancel_request,
    handle_namespace_join,
    handle_namespace_leave,
    handle_namespace_list_mine,
    handle_namespace_mark_seen,
)
from server.identity.app.namespace_ontology import (
    handle_namespace_list_ontology,
    handle_namespace_register_ontology,
)
from server.identity.app.namespace_rollback import handle_namespace_rollback
from server.identity.app.namespace_snapshot import (
    handle_namespace_restore,
    handle_namespace_snapshot,
)
from server.identity.app.namespace_summary import handle_namespace_summary
from server.identity.app.namespace_tune import handle_namespace_tune
from server.identity.app.namespace_tune_apply import (
    audit_subject as tune_apply_audit_subject,
)
from server.identity.app.namespace_tune_apply import handle_namespace_tune_apply
from server.identity.app.namespace_validate import handle_namespace_validate
from server.identity.app.namespace_worklist import handle_namespace_worklist
from server.operations.base import Operation, Role

namespace_register = Operation(
    name="namespace.register",
    input_model=NamespaceRegisterInput,
    output_model=NamespaceRegisterOutput,
    handler=handle_namespace_register,
    idempotent=True,
    # The handler checks the name: admin to update a registered namespace; a new name
    # inside a role map's writer entries or a write claim, its caller then made admin.
    required_role=Role.VIEWER,
    audit=True,
    skip_namespace_authz=True,
    deployment_scoped=True,  # The handler checks the namespace it names
)


namespace_list = Operation(
    name="namespace.list",
    maturity="experimental",
    input_model=NamespaceListInput,
    output_model=NamespaceListOutput,
    handler=handle_namespace_list,
    idempotent=True,
    # No replay: the answer depends on what the calling token may read.
    replays=False,
    # The org's namespaces, private ones included, for an org admin; the handler leaves
    # out the collections and the restricted namespaces the caller cannot read. A
    # member uses namespace.list_mine.
    required_role=Role.ORG_ADMIN,
    skip_namespace_authz=True,
    audit=False,
)


namespace_get = Operation(
    name="namespace.get",
    input_model=NamespaceGetInput,
    output_model=NamespaceGetOutput,
    handler=handle_namespace_get,
    idempotent=True,
    required_role=Role.VIEWER,
    audit=False,
)


namespace_delete = Operation(
    name="namespace.delete",
    maturity="experimental",
    input_model=NamespaceDeleteInput,
    output_model=NamespaceDeleteOutput,
    handler=handle_namespace_delete,
    idempotent=True,
    required_role=Role.ADMIN,
    audit=True,
)


namespace_browse = Operation(
    name="namespace.browse",
    input_model=NamespaceBrowseInput,
    output_model=NamespaceBrowseOutput,
    handler=handle_namespace_browse,
    idempotent=True,
    required_role=Role.VIEWER,
    audit=False,
    deployment_scoped=True,
)


namespace_join = Operation(
    name="namespace.join",
    maturity="experimental",
    input_model=NamespaceJoinInput,
    output_model=NamespaceJoinOutput,
    handler=handle_namespace_join,
    idempotent=True,
    required_role=Role.VIEWER,
    audit=True,
    # The handler applies the namespace's join rule and writes the grants row.
    skip_namespace_authz=True,
    deployment_scoped=True,  # The handler checks the namespace it names
)


namespace_leave = Operation(
    name="namespace.leave",
    maturity="experimental",
    input_model=NamespaceLeaveInput,
    output_model=NamespaceLeaveOutput,
    handler=handle_namespace_leave,
    idempotent=True,
    required_role=Role.VIEWER,
    audit=True,
    # Handler enforces that the caller has a grant on the target.
    skip_namespace_authz=True,
    deployment_scoped=True,  # The handler checks the namespace it names
)


namespace_cancel_request = Operation(
    name="namespace.cancel_request",
    maturity="experimental",
    input_model=NamespaceCancelRequestInput,
    output_model=NamespaceCancelRequestOutput,
    handler=handle_namespace_cancel_request,
    idempotent=True,
    required_role=Role.VIEWER,
    audit=True,
    # Handler is self-only: it always operates on the calling subject.
    skip_namespace_authz=True,
    deployment_scoped=True,  # The handler checks the namespace it names
)


namespace_list_mine = Operation(
    name="namespace.list_mine",
    input_model=NamespaceListMineInput,
    output_model=NamespaceListMineOutput,
    handler=handle_namespace_list_mine,
    idempotent=True,
    required_role=Role.VIEWER,
    audit=False,
    # The caller's own memberships, no namespace — a scoped
    # token is gated on its best namespace role, not refused as
    # IDENTITY_INCOMPLETE.
    deployment_scoped=True,
)


namespace_mark_seen = Operation(
    name="namespace.mark_seen",
    maturity="experimental",
    input_model=NamespaceMarkSeenInput,
    output_model=NamespaceMarkSeenOutput,
    handler=handle_namespace_mark_seen,
    idempotent=True,
    required_role=Role.VIEWER,
    writes=True,
    audit=False,
    # The handler writes only the caller's own visit row; a token with a role map, only on a
    # namespace its map names (`_refuse_outside_role_map`).
    skip_namespace_authz=True,
    deployment_scoped=True,  # The handler checks the namespace it names
)


namespace_snapshot = Operation(
    name="namespace.snapshot",
    maturity="experimental",
    input_model=NamespaceSnapshotInput,
    output_model=NamespaceSnapshotOutput,
    handler=handle_namespace_snapshot,
    idempotent=True,
    required_role=Role.ADMIN,
    audit=True,
)


namespace_restore = Operation(
    name="namespace.restore",
    maturity="experimental",
    input_model=NamespaceRestoreInput,
    output_model=NamespaceRestoreOutput,
    handler=handle_namespace_restore,
    idempotent=True,  # snapshot_id-keyed
    # The handler checks the target as namespace.register checks the name: a new one as a
    # new name, an existing one for its admin only.
    required_role=Role.VIEWER,
    audit=True,
    skip_namespace_authz=True,
    deployment_scoped=True,  # The handler checks the namespace it names
)


namespace_rollback = Operation(
    name="namespace.rollback",
    maturity="experimental",
    input_model=NamespaceRollbackInput,
    output_model=NamespaceRollbackOutput,
    handler=handle_namespace_rollback,
    # A dry run is idempotent; an apply re-inserts heads and is not.
    idempotent=False,
    required_role=Role.ADMIN,
    audit=True,
)


namespace_history_coverage = Operation(
    name="namespace.history_coverage",
    maturity="experimental",
    input_model=NamespaceHistoryCoverageInput,
    output_model=NamespaceHistoryCoverageOutput,
    handler=handle_namespace_history_coverage,
    idempotent=True,
    required_role=Role.VIEWER,
    audit=False,
)


namespace_taxonomy = Operation(
    name="namespace.taxonomy",
    input_model=NamespaceTaxonomyInput,
    output_model=NamespaceTaxonomyOutput,
    handler=handle_namespace_taxonomy,
    idempotent=True,
    required_role=Role.VIEWER,
    audit=False,
)


namespace_register_category = Operation(
    name="namespace.register_category",
    maturity="experimental",
    input_model=NamespaceRegisterCategoryInput,
    output_model=NamespaceRegisterCategoryOutput,
    handler=handle_namespace_register_category,
    idempotent=False,
    required_role=Role.WRITER,
    audit=True,
)


namespace_list_categories = Operation(
    name="namespace.list_categories",
    maturity="experimental",
    input_model=NamespaceListCategoriesInput,
    output_model=NamespaceListCategoriesOutput,
    handler=handle_namespace_list_categories,
    idempotent=True,
    required_role=Role.VIEWER,
    audit=False,
)


namespace_search_categories = Operation(
    name="namespace.search_categories",
    maturity="experimental",
    input_model=NamespaceSearchCategoriesInput,
    output_model=NamespaceSearchCategoriesOutput,
    handler=handle_namespace_search_categories,
    idempotent=True,
    required_role=Role.VIEWER,
    audit=False,
)


namespace_summary = Operation(
    name="namespace.summary",
    input_model=NamespaceSummaryInput,
    output_model=NamespaceSummaryOutput,
    handler=handle_namespace_summary,
    idempotent=True,
    required_role=Role.VIEWER,
    audit=False,
)


namespace_inventory = Operation(
    name="namespace.inventory",
    maturity="experimental",
    input_model=NamespaceInventoryInput,
    output_model=NamespaceInventoryOutput,
    handler=handle_namespace_inventory,
    idempotent=True,
    required_role=Role.VIEWER,
    audit=False,
)


namespace_validate = Operation(
    name="namespace.validate",
    session_content=True,
    input_model=NamespaceValidateInput,
    output_model=NamespaceValidateOutput,
    handler=handle_namespace_validate,
    idempotent=True,
    required_role=Role.VIEWER,
    audit=False,
)


namespace_audit = Operation(
    name="namespace.audit",
    input_model=NamespaceAuditInput,
    output_model=NamespaceAuditOutput,
    handler=handle_namespace_audit,
    idempotent=True,
    required_role=Role.VIEWER,
    audit=False,
)


namespace_tune = Operation(
    name="namespace.tune",
    maturity="experimental",
    input_model=NamespaceTuneInput,
    output_model=NamespaceTuneOutput,
    handler=handle_namespace_tune,
    idempotent=True,
    required_role=Role.VIEWER,
    audit=False,
)


namespace_tune_apply = Operation(
    name="namespace.tune_apply",
    maturity="experimental",
    input_model=NamespaceTuneApplyInput,
    output_model=NamespaceTuneApplyOutput,
    handler=handle_namespace_tune_apply,
    # A repeat finds each applied draft no longer proposed, or refused by its guard.
    idempotent=True,
    required_role=Role.WRITER,
    audit=True,
    audit_subject=tune_apply_audit_subject,
)


namespace_register_ontology = Operation(
    name="namespace.register_ontology",
    input_model=NamespaceRegisterOntologyInput,
    output_model=NamespaceRegisterOntologyOutput,
    handler=handle_namespace_register_ontology,
    idempotent=True,
    required_role=Role.ADMIN,
    audit=True,
)


namespace_list_ontology = Operation(
    name="namespace.list_ontology",
    maturity="experimental",
    input_model=NamespaceListOntologyInput,
    output_model=NamespaceListOntologyOutput,
    handler=handle_namespace_list_ontology,
    idempotent=True,
    required_role=Role.VIEWER,
    audit=False,
)


namespace_guide_get = Operation(
    name="namespace.guide_get",
    maturity="experimental",
    input_model=NamespaceGuideGetInput,
    output_model=NamespaceGuideGetOutput,
    handler=handle_namespace_guide_get,
    idempotent=True,
    required_role=Role.VIEWER,
    audit=False,
)


namespace_guide_set = Operation(
    name="namespace.guide_set",
    maturity="experimental",
    input_model=NamespaceGuideSetInput,
    output_model=NamespaceGuideSetOutput,
    handler=handle_namespace_guide_set,
    # A retry of a save that landed finds its own text current and writes nothing.
    idempotent=True,
    required_role=Role.WRITER,
    audit=True,
    audit_subject=guide_audit_subject,
)


namespace_guide_history = Operation(
    name="namespace.guide_history",
    maturity="experimental",
    input_model=NamespaceGuideHistoryInput,
    output_model=NamespaceGuideHistoryOutput,
    handler=handle_namespace_guide_history,
    idempotent=True,
    required_role=Role.VIEWER,
    audit=False,
)


namespace_worklist = Operation(
    name="namespace.worklist",
    maturity="experimental",
    input_model=NamespaceWorklistInput,
    output_model=NamespaceWorklistOutput,
    handler=handle_namespace_worklist,
    idempotent=True,
    required_role=Role.VIEWER,
    audit=False,
)


namespace_findings_history = Operation(
    name="namespace.findings_history",
    maturity="experimental",
    input_model=NamespaceFindingsHistoryInput,
    output_model=NamespaceFindingsHistoryOutput,
    handler=handle_namespace_findings_history,
    idempotent=True,
    required_role=Role.VIEWER,
    audit=False,
)


OPERATIONS: list[Operation] = [
    namespace_register,
    namespace_list,
    namespace_get,
    namespace_delete,
    namespace_browse,
    namespace_join,
    namespace_leave,
    namespace_cancel_request,
    namespace_list_mine,
    namespace_mark_seen,
    namespace_snapshot,
    namespace_restore,
    namespace_rollback,
    namespace_history_coverage,
    namespace_taxonomy,
    namespace_register_category,
    namespace_list_categories,
    namespace_search_categories,
    namespace_summary,
    namespace_inventory,
    namespace_validate,
    namespace_audit,
    namespace_tune,
    namespace_tune_apply,
    namespace_register_ontology,
    namespace_list_ontology,
    namespace_guide_get,
    namespace_guide_set,
    namespace_guide_history,
    namespace_worklist,
    namespace_findings_history,
]
