"""Domain management tools for DataHub MCP server."""

import logging
import uuid
from dataclasses import dataclass
from typing import List, Optional

from datahub.metadata.schema_classes import DomainPropertiesClass, StatusClass
from datahub.sdk.main_client import DataHubClient

from ..arg_validation import StrList
from .. import graphql_helpers
from ..version_requirements import min_version

logger = logging.getLogger(__name__)

DOMAIN_PREFIX = "urn:li:domain:"
_domains_gql = (graphql_helpers.GQL_DIR / "domains.gql").read_text()

# The server's refusal of a second domain with the same name under one parent.
_NAME_CONFLICT = "already exists in this domain"
# The server's refusal of an id that is already taken.
_ID_TAKEN = "already exists!"
# Derived domain ids are UUIDv5s in this namespace (see _derived_domain_urn).
_DOMAIN_ID_NAMESPACE = uuid.uuid5(uuid.NAMESPACE_URL, "urn:li:domain")
# Derived ids create_domain tries for one name and parent.
_DOMAIN_ID_SLOTS = 10
# Children of one parent to compare against a name: an exact match ranks near
# the top of a search for it.
_NAME_MATCH_CANDIDATES = 50
# How far move_domain walks up the hierarchy when checking for a cycle.
_MAX_DOMAIN_DEPTH = 100


def _validate_domain_urn(client: DataHubClient, domain_urn: str) -> None:
    """
    Validate that the domain URN exists in DataHub.

    Raises:
        ValueError: If the domain URN does not exist or is invalid
    """
    query = """
        query getDomain($urn: String!) {
            entity(urn: $urn) {
                urn
                type
                ... on Domain {
                    properties {
                        name
                    }
                }
            }
        }
    """

    try:
        result = graphql_helpers.execute_graphql(
            client._graph,
            query=query,
            variables={"urn": domain_urn},
            operation_name="getDomain",
        )

        entity = result.get("entity")

        if entity is None:
            raise ValueError(
                f"Domain URN does not exist in DataHub: {domain_urn}. "
                f"Please use the search tool with entity_type filter to find existing domains, "
                f"or create the domain first before assigning it."
            )

        if entity.get("type") != "DOMAIN":
            raise ValueError(
                f"The URN is not a domain entity: {domain_urn} (type: {entity.get('type')})"
            )

    except Exception as e:
        if isinstance(e, ValueError):
            raise
        raise ValueError(f"Failed to validate domain URN: {str(e)}") from e


@min_version(cloud="0.3.16", oss="1.4.0")
def set_domains(
    domain_urn: str,
    entity_urns: StrList,
) -> dict:
    """Set domain for multiple DataHub entities.

    This tool allows you to assign a domain to multiple entities in a single operation.
    Useful for organizing datasets, dashboards, and other entities into logical business domains.

    Note: Domain assignment in DataHub is entity-level only. Each entity can belong to exactly one domain.
    Setting a new domain will replace any existing domain assignment.

    Args:
        domain_urn: Domain URN to assign (e.g., "urn:li:domain:marketing")
        entity_urns: List of entity URNs to assign to the domain (e.g., dataset URNs, dashboard URNs)

    Returns:
        Dictionary with:
        - success: Boolean indicating if the operation succeeded
        - message: Success or error message

    Examples:
        # Set domain for multiple datasets
        set_domains(
            domain_urn="urn:li:domain:marketing",
            entity_urns=[
                "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.campaigns,PROD)",
                "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.customers,PROD)"
            ]
        )

        # Set domain for dashboards
        set_domains(
            domain_urn="urn:li:domain:finance",
            entity_urns=[
                "urn:li:dashboard:(urn:li:dataPlatform:looker,revenue_dashboard,PROD)",
                "urn:li:dashboard:(urn:li:dataPlatform:looker,expense_dashboard,PROD)"
            ]
        )

        # Set domain for mixed entity types
        set_domains(
            domain_urn="urn:li:domain:engineering",
            entity_urns=[
                "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.logs,PROD)",
                "urn:li:dataFlow:(urn:li:dataPlatform:airflow,etl_pipeline,PROD)",
                "urn:li:dashboard:(urn:li:dataPlatform:superset,metrics,PROD)"
            ]
        )
    """
    client = graphql_helpers.get_datahub_client()

    if not domain_urn:
        raise ValueError("domain_urn cannot be empty")
    if not entity_urns:
        raise ValueError("entity_urns cannot be empty")

    _validate_domain_urn(client, domain_urn)

    resources = []
    for resource_urn in entity_urns:
        resources.append({"resourceUrn": resource_urn})

    mutation = """
        mutation batchSetDomain($input: BatchSetDomainInput!) {
            batchSetDomain(input: $input)
        }
    """

    variables = {"input": {"domainUrn": domain_urn, "resources": resources}}

    try:
        result = graphql_helpers.execute_graphql(
            client._graph,
            query=mutation,
            variables=variables,
            operation_name="batchSetDomain",
        )

        if result.get("batchSetDomain", False):
            return {
                "success": True,
                "message": f"Successfully set domain for {len(entity_urns)} entit(ies)",
            }
        else:
            raise RuntimeError("Failed to set domain - operation returned false")

    except Exception as e:
        if isinstance(e, RuntimeError):
            raise
        raise RuntimeError(f"Error setting domain: {str(e)}") from e


@min_version(cloud="0.3.16", oss="1.4.0")
def remove_domains(
    entity_urns: StrList,
) -> dict:
    """Remove domain assignment from multiple DataHub entities.

    This tool allows you to unset the domain for multiple entities in a single operation.
    Useful for removing domain assignments when reorganizing entities or correcting misassignments.

    Args:
        entity_urns: List of entity URNs to remove domain from (e.g., dataset URNs, dashboard URNs)

    Returns:
        Dictionary with:
        - success: Boolean indicating if the operation succeeded
        - message: Success or error message

    Examples:
        # Remove domain from multiple datasets
        remove_domains(
            entity_urns=[
                "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.old_table,PROD)",
                "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.deprecated,PROD)"
            ]
        )

        # Remove domain from dashboards
        remove_domains(
            entity_urns=[
                "urn:li:dashboard:(urn:li:dataPlatform:looker,old_dashboard,PROD)",
                "urn:li:dashboard:(urn:li:dataPlatform:looker,temp_dashboard,PROD)"
            ]
        )

        # Remove domain from mixed entity types
        remove_domains(
            entity_urns=[
                "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.temp,PROD)",
                "urn:li:dataFlow:(urn:li:dataPlatform:airflow,old_pipeline,PROD)",
                "urn:li:dashboard:(urn:li:dataPlatform:superset,test,PROD)"
            ]
        )
    """
    client = graphql_helpers.get_datahub_client()

    if not entity_urns:
        raise ValueError("entity_urns cannot be empty")

    resources = []
    for resource_urn in entity_urns:
        resources.append({"resourceUrn": resource_urn})

    mutation = """
        mutation batchSetDomain($input: BatchSetDomainInput!) {
            batchSetDomain(input: $input)
        }
    """

    variables = {"input": {"domainUrn": None, "resources": resources}}

    try:
        result = graphql_helpers.execute_graphql(
            client._graph,
            query=mutation,
            variables=variables,
            operation_name="batchSetDomain",
        )

        if result.get("batchSetDomain", False):
            return {
                "success": True,
                "message": f"Successfully removed domain from {len(entity_urns)} entit(ies)",
            }
        else:
            raise RuntimeError("Failed to remove domain - operation returned false")

    except Exception as e:
        if isinstance(e, RuntimeError):
            raise
        raise RuntimeError(f"Error removing domain: {str(e)}") from e


@dataclass(frozen=True)
class _DomainPlacement:
    """Where an existing domain sits in the domain hierarchy."""

    urn: str
    name: Optional[str]
    # The direct parent; None for a top-level domain.
    parent: Optional[str]
    # Soft-deleted: the aspects remain but DataHub hides the domain. Callers
    # treat it as missing, and create_domain never reuses its id.
    deleted: bool = False


def _require_domain_urn(value: Optional[str], param: str) -> str:
    urn = (value or "").strip()
    if not urn:
        raise ValueError(f"{param} cannot be empty")
    if not urn.startswith(DOMAIN_PREFIX):
        raise ValueError(
            f"{param} must be a domain URN ({DOMAIN_PREFIX}...), got {urn!r}. "
            f"Use the search tool with an entity_type = domain filter to find domains."
        )
    return urn


def _optional_domain_urn(value: Optional[str], param: str) -> Optional[str]:
    if value is None or not value.strip():
        return None
    return _require_domain_urn(value, param)


def is_soft_deleted(client: DataHubClient, urn: str) -> bool:
    """Whether the entity's status aspect marks it removed.

    A soft-deleted entity keeps its other aspects, so reading them alone makes it
    look live.
    """
    try:
        status = client._graph.get_aspect(urn, StatusClass)
    except Exception as e:
        raise RuntimeError(f"Failed to read the status of {urn}: {str(e)}") from e
    return bool(status is not None and status.removed)


def _domain_placement(client: DataHubClient, urn: str) -> Optional[_DomainPlacement]:
    """The domain's name and direct parent, or None when no domain has this URN.

    Read from the domainProperties aspect rather than GraphQL parentDomains, which
    leaves out parents the caller cannot view and so can report a nested domain
    as top-level or under its grandparent. A soft-deleted domain comes back with
    deleted=True.
    """
    try:
        properties = client._graph.get_aspect(urn, DomainPropertiesClass)
    except Exception as e:
        raise RuntimeError(f"Failed to look up domain {urn}: {str(e)}") from e
    if properties is None:
        return None
    return _DomainPlacement(
        urn=urn,
        name=properties.name,
        parent=properties.parentDomain or None,
        deleted=is_soft_deleted(client, urn),
    )


def _live_domain(client: DataHubClient, urn: str, what: str) -> _DomainPlacement:
    """The domain at ``urn``, or a ValueError when it is missing or soft-deleted."""
    placement = _domain_placement(client, urn)
    if placement is None:
        raise ValueError(
            f"{what} does not exist in DataHub: {urn}. Use the search tool with an "
            f"entity_type = domain filter to find existing domains."
        )
    if placement.deleted:
        raise ValueError(
            f"{what} not found: {urn} has been deleted. Use the search tool with an "
            f"entity_type = domain filter to find existing domains."
        )
    return placement


def _domain_ancestors(client: DataHubClient, placement: _DomainPlacement) -> List[str]:
    """The domain's ancestors, nearest first, read from each domainProperties aspect.

    Stops at _MAX_DOMAIN_DEPTH levels or on a cycle, so a corrupt hierarchy cannot
    loop forever.
    """
    ancestors: List[str] = []
    seen = {placement.urn}
    parent = placement.parent
    while parent is not None and parent not in seen:
        if len(ancestors) >= _MAX_DOMAIN_DEPTH:
            raise RuntimeError(
                f"The domain hierarchy above {placement.urn} is deeper than "
                f"{_MAX_DOMAIN_DEPTH} levels; cannot check where it sits."
            )
        above = _domain_placement(client, parent)
        if above is not None and above.deleted:
            # A deleted ancestor ends the hierarchy as DataHub shows it.
            break
        ancestors.append(parent)
        seen.add(parent)
        parent = above.parent if above is not None else None
    return ancestors


def _derived_domain_urn(name: str, parent: Optional[str], slot: int) -> str:
    """The URN create_domain tries in ``slot`` for the domain ``name`` under ``parent``.

    The id is derived from the name and parent rather than random, so a repeated
    call finds the domain by a direct read. The server's own check for a sibling
    with the same name runs on the search index, which lags writes: two quick
    calls with random ids could both pass it and make two domains.

    Slot 0 is the usual id. A domain made this way can later be renamed or moved
    while keeping its id; the next slot is then tried, so a repeated call walks
    the same ids and stops at the same domain.
    """
    key = f"{parent or ''}/{name}" + (f"#{slot}" if slot else "")
    return f"{DOMAIN_PREFIX}{uuid.uuid5(_DOMAIN_ID_NAMESPACE, key)}"


def _find_sibling_domain(
    client: DataHubClient, name: str, parent: Optional[str]
) -> Optional[str]:
    """The URN of the domain called exactly ``name`` directly under ``parent``."""
    try:
        result = graphql_helpers.execute_graphql(
            client._graph,
            query=_domains_gql,
            variables={
                "query": name,
                "parentDomain": parent,
                "count": _NAME_MATCH_CANDIDATES,
            },
            operation_name="findDomainsByName",
        )
    except Exception as e:
        raise RuntimeError(f"Failed to search for domain {name!r}: {str(e)}") from e

    for domain in (result.get("listDomains") or {}).get("domains") or []:
        properties = (domain or {}).get("properties") or {}
        # The server compares names exactly, so this does too. The search index
        # can still list a soft-deleted domain; skip it.
        if (
            properties.get("name") == name
            and domain.get("urn")
            and not is_soft_deleted(client, str(domain["urn"]))
        ):
            return str(domain["urn"])
    return None


def _existing_domain(urn: str, description_given: bool) -> dict:
    response: dict = {"success": True, "domain_urn": urn, "created": False}
    if description_given:
        response["note"] = (
            "The domain already existed, so the description was not applied. "
            "Use update_description to change it."
        )
    return response


def _where(parent: Optional[str]) -> str:
    return f"under {parent}" if parent else "at the top level"


@min_version(cloud="0.3.16", oss="1.4.0")
def create_domain(
    name: str,
    description: Optional[str] = None,
    parent_domain_urn: Optional[str] = None,
) -> dict:
    """Create a domain, or return the existing domain with that name under the same parent.

    Domains group assets by business area (e.g. "Marketing", "Finance"). To put
    assets in a domain that may not exist yet, call create_domain, then pass the
    `domain_urn` it returns to set_domains.

    Calling create_domain again with the same name and parent is safe: it returns
    the same domain with created=false instead of making a second one. This also
    holds for a domain with that name made some other way, e.g. in the DataHub UI.

    Domain names are unique among the direct children of one parent (or among the
    top-level domains) and are compared exactly: the same name under a different
    parent is a different domain.

    Args:
        name: The domain's display name, e.g. "Marketing".
        description: Optional description. Only applied when the domain is new.
        parent_domain_urn: Optional URN of an existing domain to nest this one
            under (e.g. "urn:li:domain:marketing"). Leave it out for a top-level
            domain.

    Returns:
        Dictionary with:
        - success: True
        - domain_urn: The domain's URN, to pass to set_domains
        - created: True when this call made the domain, false when it already existed
        - note: Present when a description was given for a domain that already existed

    Examples:
        create_domain(name="Marketing", description="Campaign and customer data")
        create_domain(name="Paid Media", parent_domain_urn="urn:li:domain:marketing")
    """
    client = graphql_helpers.get_datahub_client()

    domain_name = (name or "").strip()
    if not domain_name:
        raise ValueError("name cannot be empty")
    parent = _optional_domain_urn(parent_domain_urn, "parent_domain_urn")
    if parent is not None:
        _live_domain(client, parent, "Parent domain")
    description_text = (description or "").strip()

    urn: Optional[str] = None
    for slot in range(_DOMAIN_ID_SLOTS):
        candidate = _derived_domain_urn(domain_name, parent, slot)
        placement = _domain_placement(client, candidate)
        if placement is None:
            urn = candidate
            break
        # A soft-deleted domain at this id counts as held by something else:
        # creating into it would leave its removed status, so it would stay hidden.
        if (
            not placement.deleted
            and placement.name == domain_name
            and placement.parent == parent
        ):
            return _existing_domain(candidate, bool(description_text))
    if urn is None:
        raise RuntimeError(
            f"Every id create_domain derives for {domain_name!r} {_where(parent)} is "
            f"held by a domain that has since been renamed or moved. Create this "
            f"domain in the DataHub UI, or pick another name."
        )

    # A domain with this name that was not made by this tool, e.g. in the UI.
    sibling = _find_sibling_domain(client, domain_name, parent)
    if sibling is not None:
        return _existing_domain(sibling, bool(description_text))

    domain_input: dict = {"id": urn[len(DOMAIN_PREFIX) :], "name": domain_name}
    if description_text:
        domain_input["description"] = description_text
    if parent is not None:
        domain_input["parentDomain"] = parent

    try:
        result = graphql_helpers.execute_graphql(
            client._graph,
            query=_domains_gql,
            variables={"input": domain_input},
            operation_name="createDomain",
        )
    except Exception as e:
        message = str(e)
        if _NAME_CONFLICT in message:
            # The sibling reached the search index after the lookup above.
            sibling = _find_sibling_domain(client, domain_name, parent)
            if sibling is not None:
                return _existing_domain(sibling, bool(description_text))
            raise ValueError(
                f"DataHub reports a domain named {domain_name!r} already exists "
                f"{_where(parent)}, but it could not be found. Use the search tool "
                f"with an entity_type = domain filter to find it."
            ) from e
        if _ID_TAKEN in message:
            # An overlapping call, or an earlier call whose reply was lost, made
            # this domain after the lookup above.
            placement = _domain_placement(client, urn)
            if (
                placement is not None
                and not placement.deleted
                and placement.name == domain_name
                and placement.parent == parent
            ):
                return _existing_domain(urn, bool(description_text))
        raise RuntimeError(f"Error creating domain: {message}") from e

    return {
        "success": True,
        "domain_urn": str(result.get("createDomain") or urn),
        "created": True,
    }


@min_version(cloud="0.3.16", oss="1.4.0")
def move_domain(
    domain_urn: str,
    parent_domain_urn: Optional[str] = None,
) -> dict:
    """Move a domain under another domain, or to the top level.

    The domain keeps its URN, its sub-domains and its assets; only its place in
    the domain hierarchy changes. Moving a domain to where it already is succeeds
    without changing anything.

    A domain cannot be moved under itself or under one of its own sub-domains,
    and its name must be free among the children of the new parent.

    Args:
        domain_urn: URN of the domain to move (e.g. "urn:li:domain:paid-media").
        parent_domain_urn: URN of the domain to move it under. Leave it out to
            make the domain a top-level domain.

    Returns:
        Dictionary with:
        - success: True
        - message: What was done

    Examples:
        move_domain(domain_urn="urn:li:domain:paid-media", parent_domain_urn="urn:li:domain:marketing")
        move_domain(domain_urn="urn:li:domain:paid-media")  # to the top level
    """
    client = graphql_helpers.get_datahub_client()

    urn = _require_domain_urn(domain_urn, "domain_urn")
    parent = _optional_domain_urn(parent_domain_urn, "parent_domain_urn")

    placement = _live_domain(client, urn, "Domain")

    if parent is not None:
        if parent == urn:
            raise ValueError(f"A domain cannot be moved under itself: {urn}")
        parent_placement = _live_domain(client, parent, "Parent domain")
        if urn in _domain_ancestors(client, parent_placement):
            raise ValueError(
                f"Cannot move {urn} under {parent}: {parent} is one of its own "
                f"sub-domains. Pick a parent outside this domain's subtree, or leave "
                f"out parent_domain_urn to move it to the top level."
            )

    if placement.parent == parent:
        return {
            "success": True,
            "message": f"Domain {urn} is already {_where(parent)}; nothing changed.",
        }

    try:
        result = graphql_helpers.execute_graphql(
            client._graph,
            query=_domains_gql,
            variables={"input": {"resourceUrn": urn, "parentDomain": parent}},
            operation_name="moveDomain",
        )
    except Exception as e:
        message = str(e)
        if "descendant" in message:
            raise ValueError(
                f"DataHub refused to move {urn} under {parent}: a domain cannot be "
                f"moved under one of its own sub-domains."
            ) from e
        if "already exists in the destination domain" in message:
            raise ValueError(
                f"DataHub refused to move {urn}: a domain named {placement.name!r} "
                f"already exists {_where(parent)}. Rename one of them first."
            ) from e
        raise RuntimeError(f"Error moving domain: {message}") from e

    if not result.get("moveDomain", False):
        raise RuntimeError("Failed to move domain - operation returned false")

    destination = f"under {parent}" if parent else "to the top level"
    return {"success": True, "message": f"Moved domain {urn} {destination}"}
