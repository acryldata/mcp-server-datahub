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

# GMS reports a taken id as error text only.
_ID_TAKEN = "already exists!"
# Same namespace and key as DataHub Core's create_data_product, so each server
# finds data products the other made.
_DATA_PRODUCT_ID_NAMESPACE = uuid.uuid5(uuid.NAMESPACE_URL, "urn:li:dataProduct")
_DATA_PRODUCT_ID_SLOTS = 10
# An exact name match ranks near the top of a search for it.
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
    """From the aspects, because GraphQL's resolved entities and the search and
    relationship indexes can omit or lag what the data product actually holds."""

    urn: str
    name: Optional[str]
    domain: Optional[str]
    parent: Optional[str]
    assets: Tuple[str, ...]
    deleted: bool = False


def _data_product_info(client: DataHubClient, urn: str) -> Optional[_DataProductInfo]:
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
    """When the response is inconclusive, assume support: the create call then
    fails with an unknown-field error that is reported as an old server."""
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
    """The create resolver echoes its whole input in every later failure
    (authorization, ingestion), so the field name alone does not mean an old
    server; only a GraphQL validation error does."""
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
    urns: List[str] = []
    for value in entity_urns or []:
        urn = (value or "").strip()
        if urn and urn not in urns:
            urns.append(urn)
    if not urns:
        raise ValueError("entity_urns cannot be empty")
    return urns


def _derived_urn(domain: str, parent: Optional[str], name: str, slot: int) -> str:
    """Derived, not random, so a retry finds the data product by a direct read;
    GMS has no name check for data products. Later slots cover one at an earlier
    id that was since renamed or moved."""
    key = f"{domain}/{parent or ''}/{name}" + (f"#{slot}" if slot else "")
    return f"{DATA_PRODUCT_PREFIX}{uuid.uuid5(_DATA_PRODUCT_ID_NAMESPACE, key)}"


def _matches(
    info: _DataProductInfo, domain: str, parent: Optional[str], name: str
) -> bool:
    # Never reuse a soft-deleted data product's id: the create would keep its
    # removed status, so the new data product would stay hidden.
    return (
        not info.deleted
        and info.name == name
        and info.domain == domain
        and info.parent == parent
    )


def _find_sibling_data_product(
    client: DataHubClient, domain: str, parent: Optional[str], name: str
) -> Optional[str]:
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
        # The search index lags writes.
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

    Pass the returned `data_product_urn` to add_assets_to_data_product. Safe to
    retry: an existing data product with the same exact name, domain and parent
    (including one made in the UI) is returned with created=false.

    Args:
        domain_urn: Existing domain it belongs to; create it with create_domain if needed.
        name: Display name, e.g. "Customer 360".
        description: Only applied when the data product is new.
        parent_data_product_urn: Existing data product to nest under. Needs
            DataHub 1.8.0 or later; older servers return an error saying so.

    Returns:
        Dictionary with:
        - success: True
        - data_product_urn: The data product's URN
        - created: Whether this call made the data product
        - note: Present when a description was given for an existing data product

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

    # Catches same-name data products with other ids, e.g. made in the UI.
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
            # A concurrent call, or an earlier one whose reply was lost.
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
    """Add assets to a data product, skipping assets already in it.

    If the server allows several data products per asset, assets keep their other
    data products. Otherwise (the default on most servers) adding an asset moves it
    out of the data product it was in; the message names any asset moved.

    Args:
        data_product_urn: The data product.
        entity_urns: Assets to add (datasets, dashboards, charts, pipelines, ...).

    Returns:
        Dictionary with:
        - success: True
        - added: Assets this call added
        - already_present: Assets that were already in the data product
        - replaced_existing: True when assets were added on a server that keeps
          one data product per asset; false otherwise or when nothing was added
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

    # The relationship index can lag the data product's own assets list.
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
    """Remove assets from a data product, leaving their other data products alone.

    Assets not in the data product are skipped. On a server that keeps one data
    product per asset, an asset that is somehow also in other data products is
    refused, since that server can only remove it from all of them.

    Args:
        data_product_urn: The data product.
        entity_urns: Assets to remove.

    Returns:
        Dictionary with:
        - success: True
        - removed: Assets this call removed
        - not_in_data_product: Assets that were not in the data product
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

    # The relationship index can lag the data product's own assets list.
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
        # A null unset removes an asset from every data product it is in.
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
        # The unset walks the lagging relationship index and returns true even
        # when it finds no edges, so check the data product itself.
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
