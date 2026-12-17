"""The `collection` operations; wire models are in models_collections.py."""

from __future__ import annotations

from server.identity.api.models_collections import (
    CollectionBudgetSetInput,
    CollectionBudgetSetOutput,
    CollectionCreateInput,
    CollectionCreateOutput,
    CollectionDeleteInput,
    CollectionDeleteOutput,
    CollectionDocumentRulesSetInput,
    CollectionDocumentRulesSetOutput,
    CollectionListInput,
    CollectionListOutput,
    CollectionMoveInput,
    CollectionMoveOutput,
)
from server.identity.app.collection_budgets import handle_collection_budget_set
from server.identity.app.collection_document_rules import handle_collection_document_rules_set
from server.identity.app.collections import (
    create_audit_namespace,
    create_audit_subject,
    handle_collection_create,
    handle_collection_delete,
    handle_collection_list,
    handle_collection_move,
)
from server.operations.base import PUBLISHER_WAIT_TIMEOUT_S, Operation, Role

collection_create = Operation(
    name="collection.create",
    maturity="experimental",
    input_model=CollectionCreateInput,
    output_model=CollectionCreateOutput,
    handler=handle_collection_create,
    idempotent=True,
    # The collection does not exist yet; the handler checks writer on the
    # parent, and the creator becomes its admin.
    required_role=Role.VIEWER,
    audit=True,
    audit_subject=create_audit_subject,
    audit_namespace=create_audit_namespace,
    skip_namespace_authz=True,
    # The handler checks the parent, and a scoped token's map must name the new
    # collection at writer.
    deployment_scoped=True,
)

collection_move = Operation(
    name="collection.move",
    maturity="experimental",
    input_model=CollectionMoveInput,
    output_model=CollectionMoveOutput,
    handler=handle_collection_move,
    idempotent=True,
    # Admin on the collection moved; writer on the new parent, checked by the handler.
    required_role=Role.ADMIN,
    audit=True,
)

collection_budget_set = Operation(
    name="collection.budget_set",
    maturity="experimental",
    input_model=CollectionBudgetSetInput,
    output_model=CollectionBudgetSetOutput,
    handler=handle_collection_budget_set,
    idempotent=True,
    required_role=Role.ADMIN,
    audit=True,
)

collection_document_rules_set = Operation(
    name="collection.document_rules_set",
    maturity="experimental",
    input_model=CollectionDocumentRulesSetInput,
    output_model=CollectionDocumentRulesSetOutput,
    handler=handle_collection_document_rules_set,
    idempotent=True,
    # Admin on the collection; the handler refuses an agent and any call not over HTTP.
    required_role=Role.ADMIN,
    audit=True,
)

collection_list = Operation(
    name="collection.list",
    maturity="experimental",
    input_model=CollectionListInput,
    output_model=CollectionListOutput,
    handler=handle_collection_list,
    idempotent=True,
    # Lists only what the caller's grants reach (a scoped token: no further
    # than its claim), so a scoped token is gated on its best namespace role.
    required_role=Role.VIEWER,
    audit=False,
    skip_namespace_authz=True,
    deployment_scoped=True,
)

collection_delete = Operation(
    name="collection.delete",
    maturity="experimental",
    input_model=CollectionDeleteInput,
    output_model=CollectionDeleteOutput,
    handler=handle_collection_delete,
    idempotent=True,
    required_role=Role.ADMIN,
    audit=True,
    client_timeout_s=PUBLISHER_WAIT_TIMEOUT_S,  # the erasure runs inline
)

OPERATIONS: list[Operation] = [
    collection_budget_set,
    collection_create,
    collection_document_rules_set,
    collection_move,
    collection_list,
    collection_delete,
]
