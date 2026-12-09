"""Data product tools for DataHub MCP server."""

import logging
import uuid
from dataclasses import dataclass
from typing import Dict, List, Optional, Set, Tuple

from datahub.metadata.schema_classes import DataProductPropertiesClass, DomainsClass
from datahub.sdk.main_client import DataHubClient

from ..arg_validation import StrList
from .. import graphql_helpers
from ..version_requirements import min_version
from .domains import _require_domain_urn, _validate_domain_urn, is_soft_deleted

logger = logging.getLogger(__name__)

DATA_PRODUCT_PREFIX = "urn:li:dataProduct:"
_data_products_gql = (graphql_helpers.GQL_DIR / "data_products.gql").read_text()
_data_product_settings_gql = (
    graphql_helpers.GQL_DIR / "data_product_settings.gql"
).read_text()
_data_products_multi_gql = (
    graphql_helpers.GQL_DIR / "data_products_multi.gql"
).read_text()

# The server's refusal of an id that is already taken.
_ID_TAKEN = "already exists!"
# Derived data product ids are UUIDv5s in this namespace (see _derived_urn).
_DATA_PRODUCT_ID_NAMESPACE = uuid.uuid5(uuid.NAMESPACE_URL, "urn:li:dataProduct")
# Derived ids create_data_product tries for one domain, parent and name.
_DATA_PRODUCT_ID_SLOTS = 10
# Data products of one domain to compare against a name: an exact match ranks
# near the top of a search for it.
_NAME_MATCH_CANDIDATES = 50
_FIND_DATA_PRODUCTS = (
    "Use the search tool with an entity_type = dataProduct filter to find data "
    "products, or create one with create_data_product."
)
_NO_NESTED_DATA_PRODUCTS = (
    "This DataHub server does not support nested data products "
    "(parent_data_product_urn); they need DataHub 1.8.0 or later. Leave out "
    "parent_data_product_urn to create a top-level data product."
)


@dataclass(frozen=True)
class _DataProductInfo:
    """A data product as its own aspects record it.

    Read from the dataProductProperties and domains aspects rather than from
    GraphQL, whose resolved entities and search index can leave things out or lag.
    """

    urn: str
    name: Optional[str]
    domain: Optional[str]
    parent: Optional[str]
    # The assets the data product holds: the source of truth for membership.
    assets: Tuple[str, ...]
    # Soft-deleted: the aspects remain but DataHub hides the data product.
    # Callers treat it as missing, and create_data_product never reuses its id.
    deleted: bool = False


def _data_product_info(client: DataHubClient, urn: str) -> Optional[_DataProductInfo]:
    """The data product at ``urn``, or None when there is none."""
    try:
        properties = client._graph.get_aspect(urn, DataProductPropertiesClass)
        if properties is None:
            return None
        domains = client._graph.get_aspect(urn, DomainsClass)
    except Exception as e:
        raise RuntimeError(f"Failed to look up data product {urn}: {str(e)}") from e
    return _DataProductInfo(
        urn=urn,
        name=properties.name,
        domain=domains.domains[0] if domains is not None and domains.domains else None,
        parent=getattr(properties, "parentDataProduct", None) or None,
        assets=tuple(str(asset.destinationUrn) for asset in properties.assets or []),
        deleted=is_soft_deleted(client, urn),
    )


def _server_has_nested_data_products(client: DataHubClient, urn: str) -> bool:
    """Whether the server's GraphQL schema has parentDataProduct (DataHub 1.8.0+).

    execute_graphql drops the tagged parentDataProduct line on servers without
    it, so the key is missing from the response there. When the response says
    nothing either way, assume support: createDataProduct still refuses an
    unknown input field, and that refusal is reported as an old server.
    """
    try:
        result = graphql_helpers.execute_graphql(
            client._graph,
            query=_data_products_gql,
            variables={"urn": urn},
            operation_name="getDataProduct",
        )
    except Exception as e:
        raise RuntimeError(f"Failed to look up data product {urn}: {str(e)}") from e
    properties = (result.get("entity") or {}).get("properties")
    if not isinstance(properties, dict):
        return True
    return "parentDataProduct" in properties


def _is_unknown_parent_field_error(message: str) -> bool:
    """Whether the server rejected parentDataProduct as an unknown input field.

    Only a GraphQL validation error about that field means an old server. The
    create resolver wraps every later failure (authorization, ingestion) in a
    message that repeats the whole input, parentDataProduct included.
    """
    if "parentDataProduct" not in message:
        return False
    if "Failed to create a new DataProduct" in message:
        return False
    return any(
        marker in message
        for marker in (
            "Validation error",
            "ValidationError",
            "WrongType",
            "FieldUndefined",
            "is not defined for input",
            "not present in the input type",
        )
    )


def _require_data_product_urn(value: Optional[str], param: str) -> str:
    urn = (value or "").strip()
    if not urn:
        raise ValueError(f"{param} cannot be empty")
    if not urn.startswith(DATA_PRODUCT_PREFIX):
        raise ValueError(
            f"{param} must be a data product URN ({DATA_PRODUCT_PREFIX}...), got "
            f"{urn!r}. {_FIND_DATA_PRODUCTS}"
        )
    return urn


def _require_existing_data_product(
    client: DataHubClient, value: Optional[str], param: str
) -> _DataProductInfo:
    urn = _require_data_product_urn(value, param)
    info = _data_product_info(client, urn)
    if info is None:
        raise ValueError(
            f"Data product does not exist in DataHub: {urn}. {_FIND_DATA_PRODUCTS}"
        )
    if info.deleted:
        raise ValueError(
            f"Data product not found: {urn} has been deleted. {_FIND_DATA_PRODUCTS}"
        )
    return info


def _require_entity_urns(entity_urns: List[str]) -> List[str]:
    """The URNs stripped and de-duplicated, in the order given."""
    urns: List[str] = []
    for value in entity_urns or []:
        urn = (value or "").strip()
        if urn and urn not in urns:
            urns.append(urn)
    if not urns:
        raise ValueError("entity_urns cannot be empty")
    return urns


def _derived_urn(domain: str, parent: Optional[str], name: str, slot: int) -> str:
    """The URN create_data_product tries in ``slot`` for ``name``.

    The id is derived from the domain, parent and name rather than random, so a
    repeated call finds the data product by a direct read instead of making a
    second one. A data product made this way can later be renamed or moved while
    keeping its id; the next slot is then tried.
    """
    key = f"{domain}/{parent or ''}/{name}" + (f"#{slot}" if slot else "")
    return f"{DATA_PRODUCT_PREFIX}{uuid.uuid5(_DATA_PRODUCT_ID_NAMESPACE, key)}"


def _matches(
    info: _DataProductInfo, domain: str, parent: Optional[str], name: str
) -> bool:
    # A soft-deleted data product never matches: as a derived id it counts as held
    # by something else (creating into it would leave it hidden), and as a search
    # hit it is skipped.
    return (
        not info.deleted
        and info.name == name
        and info.domain == domain
        and info.parent == parent
    )


def _find_sibling_data_product(
    client: DataHubClient, domain: str, parent: Optional[str], name: str
) -> Optional[str]:
    """The URN of the data product called exactly ``name`` in ``domain`` under ``parent``."""
    try:
        result = graphql_helpers.execute_graphql(
            client._graph,
            query=_data_products_gql,
            variables={
                "query": name,
                "domainUrn": domain,
                "count": _NAME_MATCH_CANDIDATES,
            },
            operation_name="findDataProducts",
        )
    except Exception as e:
        raise RuntimeError(
            f"Failed to search for data product {name!r}: {str(e)}"
        ) from e

    search = result.get("searchAcrossEntities") or {}
    for hit in search.get("searchResults") or []:
        entity = (hit or {}).get("entity") or {}
        properties = entity.get("properties") or {}
        if properties.get("name") != name or not entity.get("urn"):
            continue
        # The search index can lag; confirm the domain and parent on the aspects.
        info = _data_product_info(client, str(entity["urn"]))
        if info is not None and _matches(info, domain, parent, name):
            return info.urn
    return None


def _existing_data_product(urn: str, description_given: bool) -> dict:
    response: dict = {"success": True, "data_product_urn": urn, "created": False}
    if description_given:
        response["note"] = (
            "The data product already existed, so the description was not "
            "applied. Use update_description to change it."
        )
    return response


def _memberships(client: DataHubClient, urns: List[str]) -> Dict[str, Set[str]]:
    """The data products each asset belongs to. Assets that do not exist are left out."""
    try:
        result = graphql_helpers.execute_graphql(
            client._graph,
            query=_data_products_gql,
            variables={"urns": urns},
            operation_name="getDataProductMemberships",
        )
    except Exception as e:
        raise RuntimeError(
            f"Failed to look up the data products of the assets: {str(e)}"
        ) from e

    memberships: Dict[str, Set[str]] = {}
    for entity in result.get("entities") or []:
        if not entity or not entity.get("urn"):
            continue
        relationships = (entity.get("relationships") or {}).get("relationships") or []
        memberships[str(entity["urn"])] = {
            str(rel["entity"]["urn"])
            for rel in relationships
            if rel and rel.get("entity") and rel["entity"].get("urn")
        }
    return memberships


def _multiple_data_products_allowed(client: DataHubClient) -> bool:
    """Whether the server lets an asset belong to several data products.

    Servers older than the multipleDataProductsPerAsset flag allow one data
    product per asset.
    """
    try:
        result = graphql_helpers.execute_graphql(
            client._graph,
            query=_data_product_settings_gql,
            operation_name="getDataProductSettings",
        )
    except Exception as e:
        raise RuntimeError(
            f"Failed to read the server's data product settings: {str(e)}"
        ) from e
    flags = ((result.get("appConfig") or {}).get("featureFlags")) or {}
    return bool(flags.get("multipleDataProductsPerAsset", False))


def _run_membership_mutation(
    client: DataHubClient, *, query: str, operation_name: str, mutation_input: dict
) -> None:
    try:
        result = graphql_helpers.execute_graphql(
            client._graph,
            query=query,
            variables={"input": mutation_input},
            operation_name=operation_name,
        )
    except Exception as e:
        raise RuntimeError(f"Error running {operation_name}: {str(e)}") from e
    if not result.get(operation_name, False):
        raise RuntimeError(f"{operation_name} failed - operation returned false")


@min_version(cloud="0.3.16", oss="1.4.0")
def create_data_product(
    domain_urn: str,
    name: str,
    description: Optional[str] = None,
    parent_data_product_urn: Optional[str] = None,
) -> dict:
    """Create a data product in a domain, or return the existing one with that name.

    A data product groups assets (datasets, dashboards, pipelines, ...) that are
    published together for a purpose, and belongs to one domain. Add assets to it
    with add_assets_to_data_product, passing the `data_product_urn` returned here.

    Calling create_data_product again with the same domain, name and parent is
    safe: it returns the same data product with created=false instead of making a
    second one. This also holds for a data product with that name made some other
    way, e.g. in the DataHub UI.

    Args:
        domain_urn: URN of the existing domain the data product belongs to
            (e.g. "urn:li:domain:marketing"). Create it with create_domain if needed.
        name: The data product's display name, e.g. "Customer 360".
        description: Optional description. Only applied when the data product is new.
        parent_data_product_urn: Optional URN of an existing data product to nest
            this one under. Needs a server with nested data products (DataHub 1.8.0
            or later); older servers return an error saying so.

    Returns:
        Dictionary with:
        - success: True
        - data_product_urn: The data product's URN
        - created: True when this call made the data product, false when it already existed
        - note: Present when a description was given for a data product that already existed

    Examples:
        create_data_product(domain_urn="urn:li:domain:marketing", name="Customer 360")
    """
    client = graphql_helpers.get_datahub_client()

    product_name = (name or "").strip()
    if not product_name:
        raise ValueError("name cannot be empty")
    domain = _require_domain_urn(domain_urn, "domain_urn")
    _validate_domain_urn(client, domain)
    if is_soft_deleted(client, domain):
        raise ValueError(
            f"Domain not found: {domain} has been deleted. Use the search tool with "
            f"an entity_type = domain filter to find existing domains."
        )

    parent: Optional[str] = None
    if parent_data_product_urn is not None and parent_data_product_urn.strip():
        parent_info = _require_existing_data_product(
            client, parent_data_product_urn, "parent_data_product_urn"
        )
        if not _server_has_nested_data_products(client, parent_info.urn):
            raise ValueError(_NO_NESTED_DATA_PRODUCTS)
        parent = parent_info.urn
    description_text = (description or "").strip()

    urn: Optional[str] = None
    for slot in range(_DATA_PRODUCT_ID_SLOTS):
        candidate = _derived_urn(domain, parent, product_name, slot)
        info = _data_product_info(client, candidate)
        if info is None:
            urn = candidate
            break
        if _matches(info, domain, parent, product_name):
            return _existing_data_product(candidate, bool(description_text))
    if urn is None:
        raise RuntimeError(
            f"Every id create_data_product derives for {product_name!r} in {domain} "
            f"is held by a data product that has since been renamed or moved. "
            f"Create this data product in the DataHub UI, or pick another name."
        )

    # A data product with this name that was not made by this tool, e.g. in the UI.
    sibling = _find_sibling_data_product(client, domain, parent, product_name)
    if sibling is not None:
        return _existing_data_product(sibling, bool(description_text))

    properties: dict = {"name": product_name}
    if description_text:
        properties["description"] = description_text
    if parent is not None:
        properties["parentDataProduct"] = parent
    product_input = {
        "id": urn[len(DATA_PRODUCT_PREFIX) :],
        "domainUrn": domain,
        "properties": properties,
    }

    try:
        result = graphql_helpers.execute_graphql(
            client._graph,
            query=_data_products_gql,
            variables={"input": product_input},
            operation_name="createDataProduct",
        )
    except Exception as e:
        message = str(e)
        if _ID_TAKEN in message:
            # An overlapping call, or an earlier call whose reply was lost, made
            # this data product after the lookup above.
            info = _data_product_info(client, urn)
            if info is not None and _matches(info, domain, parent, product_name):
                return _existing_data_product(urn, bool(description_text))
        if parent is not None and _is_unknown_parent_field_error(message):
            raise ValueError(_NO_NESTED_DATA_PRODUCTS) from e
        raise RuntimeError(f"Error creating data product: {message}") from e

    created = (result.get("createDataProduct") or {}).get("urn") or urn
    return {"success": True, "data_product_urn": str(created), "created": True}


@min_version(cloud="0.3.16", oss="1.4.0")
def add_assets_to_data_product(
    data_product_urn: str,
    entity_urns: StrList,
) -> dict:
    """Add assets to a data product.

    Assets already in the data product are skipped and listed in `already_present`.

    Whether an asset can belong to several data products depends on the server.
    When it can, the assets are added and keep their other data products. When it
    cannot (the default on most servers), adding an asset here takes it out of the
    data product it was in. `replaced_existing` says which of the two ran: it is
    true when assets were added on a server that keeps one data product per asset,
    and false when the server allows several or nothing was added. The message
    names any asset that was moved out of another data product.

    Args:
        data_product_urn: URN of the data product (e.g. "urn:li:dataProduct:customer-360").
        entity_urns: URNs of the assets to add (datasets, dashboards, charts,
            pipelines, ML models, ...).

    Returns:
        Dictionary with:
        - success: True
        - added: Asset URNs this call added
        - already_present: Asset URNs that were already in the data product
        - replaced_existing: True when assets were added on a server that keeps one
          data product per asset (so they left any data product they were in);
          false when the server allows several, or when nothing was added
        - message: What was done

    Examples:
        add_assets_to_data_product(
            data_product_urn="urn:li:dataProduct:customer-360",
            entity_urns=[
                "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.customers,PROD)"
            ]
        )
    """
    client = graphql_helpers.get_datahub_client()

    info = _require_existing_data_product(client, data_product_urn, "data_product_urn")
    product = info.urn
    urns = _require_entity_urns(entity_urns)

    memberships = _memberships(client, urns)
    missing = [urn for urn in urns if urn not in memberships]
    if missing:
        raise ValueError(
            f"The following entity URNs do not exist in DataHub: {', '.join(missing)}"
        )

    # The data product's own assets list says what is in it; the relationship
    # index can lag behind it.
    already_present = [urn for urn in urns if urn in info.assets]
    to_add = [urn for urn in urns if urn not in info.assets]
    if not to_add:
        return {
            "success": True,
            "added": [],
            "already_present": already_present,
            "replaced_existing": False,
            "message": (
                f"All {len(already_present)} asset(s) are already in {product}; "
                f"nothing changed."
            ),
        }

    if _multiple_data_products_allowed(client):
        _run_membership_mutation(
            client,
            query=_data_products_multi_gql,
            operation_name="batchAddToDataProducts",
            mutation_input={"dataProductUrns": [product], "resourceUrns": to_add},
        )
        single_membership = False
        moved: List[str] = []
    else:
        single_membership = True
        moved = [urn for urn in to_add if memberships[urn] - {product}]
        _run_membership_mutation(
            client,
            query=_data_products_gql,
            operation_name="batchSetDataProduct",
            mutation_input={"dataProductUrn": product, "resourceUrns": to_add},
        )

    message = f"Added {len(to_add)} asset(s) to {product}"
    if already_present:
        message += f"; {len(already_present)} were already in it"
    if single_membership:
        message += ". This server keeps one data product per asset"
        if moved:
            message += (
                f", so these asset(s) were moved out of their previous data "
                f"product: {', '.join(moved)}"
            )
    return {
        "success": True,
        "added": to_add,
        "already_present": already_present,
        "replaced_existing": single_membership,
        "message": message,
    }


@min_version(cloud="0.3.16", oss="1.4.0")
def remove_assets_from_data_product(
    data_product_urn: str,
    entity_urns: StrList,
) -> dict:
    """Remove assets from a data product.

    Only membership of this data product changes: the assets and any other data
    products they belong to are left alone. Assets that are not in this data
    product are skipped and listed in `not_in_data_product`.

    Args:
        data_product_urn: URN of the data product (e.g. "urn:li:dataProduct:customer-360").
        entity_urns: URNs of the assets to remove.

    Returns:
        Dictionary with:
        - success: True
        - removed: Asset URNs this call removed
        - not_in_data_product: Asset URNs that were not in the data product
        - message: What was done

    Examples:
        remove_assets_from_data_product(
            data_product_urn="urn:li:dataProduct:customer-360",
            entity_urns=[
                "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.old_customers,PROD)"
            ]
        )
    """
    client = graphql_helpers.get_datahub_client()

    info = _require_existing_data_product(client, data_product_urn, "data_product_urn")
    product = info.urn
    urns = _require_entity_urns(entity_urns)

    # The data product's own assets list says what is in it; the relationship
    # index can lag behind it.
    to_remove = [urn for urn in urns if urn in info.assets]
    not_in_data_product = [urn for urn in urns if urn not in to_remove]
    if not to_remove:
        return {
            "success": True,
            "removed": [],
            "not_in_data_product": not_in_data_product,
            "message": (
                f"None of the {len(urns)} asset(s) are in {product}; nothing changed."
            ),
        }

    if _multiple_data_products_allowed(client):
        _run_membership_mutation(
            client,
            query=_data_products_multi_gql,
            operation_name="batchRemoveFromDataProducts",
            mutation_input={"dataProductUrns": [product], "resourceUrns": to_remove},
        )
    else:
        # With one data product per asset, unsetting takes each asset out of the
        # data product it is in, which is this one. The relationship index says
        # whether an asset is also in another data product.
        memberships = _memberships(client, to_remove)
        others = [urn for urn in to_remove if memberships.get(urn, set()) - {product}]
        if others:
            raise RuntimeError(
                f"Cannot remove only {product} from {', '.join(others)}: they also "
                f"belong to other data products, and this server can only take an "
                f"asset out of all its data products at once. Remove them in the "
                f"DataHub UI instead."
            )
        _run_membership_mutation(
            client,
            query=_data_products_gql,
            operation_name="batchSetDataProduct",
            mutation_input={"dataProductUrn": None, "resourceUrns": to_remove},
        )
        # The unset finds an asset's data products through the relationship
        # index, which can lag, and reports success even when it found none.
        # Check this data product's own assets list.
        after = _data_product_info(client, product)
        still_there = [
            urn for urn in to_remove if after is not None and urn in after.assets
        ]
        if still_there:
            removed = [urn for urn in to_remove if urn not in still_there]
            raise RuntimeError(
                f"DataHub reported success, but {', '.join(still_there)} "
                f"{'is' if len(still_there) == 1 else 'are'} still in {product}"
                + (f" ({', '.join(removed)} removed)" if removed else "")
                + ". Its index of data product membership may lag behind; "
                "calling remove_assets_from_data_product again is safe."
            )

    message = f"Removed {len(to_remove)} asset(s) from {product}"
    if not_in_data_product:
        message += f"; {len(not_in_data_product)} were not in it"
    return {
        "success": True,
        "removed": to_remove,
        "not_in_data_product": not_in_data_product,
        "message": message,
    }
