"""Tests for the data product tools."""

from typing import Any, Callable, Dict, List, Optional, Union
from unittest.mock import MagicMock, patch

import pytest

from datahub_integrations.mcp import graphql_helpers
from datahub_integrations.mcp.tools.data_products import (
    _derived_urn,
    add_assets_to_data_product,
    create_data_product,
    remove_assets_from_data_product,
)

Handler = Union[dict, Exception, Callable[[str, dict], Any]]

DOMAIN = "urn:li:domain:marketing"
PRODUCT = "urn:li:dataProduct:customer-360"
OTHER_PRODUCT = "urn:li:dataProduct:other"
PARENT_PRODUCT = "urn:li:dataProduct:parent"
DS_A = "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.a,PROD)"
DS_B = "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.b,PROD)"
DS_C = "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.c,PROD)"


class FakeGraph:
    """Answers execute_graphql by operation name and records every call.

    Handlers that are callables get (query, variables), so a test can tell the
    query execute_graphql sent with #[NEWER_GMS] lines on from its fallback.
    """

    def __init__(self, handlers: Dict[str, Handler]) -> None:
        self.handlers = handlers
        self.calls: List[tuple] = []

    def __call__(
        self,
        query: str,
        variables: Optional[dict] = None,
        operation_name: Optional[str] = None,
    ) -> Any:
        self.calls.append((operation_name, variables))
        handler = self.handlers[operation_name or ""]
        if callable(handler):
            handler = handler(query, variables or {})
        if isinstance(handler, Exception):
            raise handler
        return handler

    def ops(self) -> List[str]:
        return [op for op, _ in self.calls]

    def variables_of(self, operation_name: str) -> dict:
        matches = [v for op, v in self.calls if op == operation_name]
        assert len(matches) == 1, f"{operation_name} called {len(matches)} times"
        return matches[0]


@pytest.fixture(autouse=True)
def _clear_newer_gms_cache():
    graphql_helpers._newer_gms_fields_support_cache.clear()
    yield
    graphql_helpers._newer_gms_fields_support_cache.clear()


def _run(fake: FakeGraph, fn: Callable, **kwargs: Any) -> Any:
    client = MagicMock()
    client._graph.execute_graphql.side_effect = fake
    with patch(
        "datahub_integrations.mcp.graphql_helpers.get_datahub_client",
        return_value=client,
    ):
        return fn(**kwargs)


def _product_entity(
    urn: str,
    name: str,
    domain: Optional[str] = DOMAIN,
    parent: Optional[str] = None,
    nested_supported: bool = True,
) -> dict:
    properties: dict = {"name": name}
    if nested_supported:
        properties["parentDataProduct"] = {"urn": parent} if parent else None
    return {
        "urn": urn,
        "type": "DATA_PRODUCT",
        "properties": properties,
        "domain": {"domain": {"urn": domain}} if domain else None,
    }


def _products(products: Dict[str, dict]) -> Callable[[str, dict], dict]:
    """getDataProduct handler: the given data products exist, every other URN is free."""
    return lambda q, v: {"entity": products.get(v["urn"])}


DOMAIN_EXISTS = {
    "entity": {"urn": DOMAIN, "type": "DOMAIN", "properties": {"name": "Marketing"}}
}
NO_SEARCH_HITS = {"searchAcrossEntities": {"searchResults": []}}


def _memberships(members: Dict[str, List[str]]) -> Callable[[str, dict], dict]:
    """getDataProductMemberships handler: asset -> data products. Unknown assets are null."""

    def handler(query: str, variables: dict) -> dict:
        entities = []
        for urn in variables["urns"]:
            if urn not in members:
                entities.append(None)
                continue
            entities.append(
                {
                    "urn": urn,
                    "relationships": {
                        "relationships": [
                            {"entity": {"urn": dp}} for dp in members[urn]
                        ]
                    },
                }
            )
        return {"entities": entities}

    return handler


def _settings(multiple: bool) -> dict:
    return {
        "appConfig": {
            "featureFlags": {
                "readOnlyModeEnabled": False,
                "multipleDataProductsPerAsset": multiple,
            }
        }
    }


def _settings_on_server_without_flag(query: str, variables: dict) -> dict:
    """An older server: the flag is unknown, so only the fallback query works."""
    active = [
        line
        for line in query.splitlines()
        if "multipleDataProductsPerAsset" in line and not line.lstrip().startswith("#")
    ]
    if active:
        raise Exception(
            "Validation error (FieldUndefined@[appConfig/featureFlags/"
            "multipleDataProductsPerAsset]) : Field 'multipleDataProductsPerAsset' "
            "in type 'FeatureFlagsConfig' is undefined"
        )
    return {"appConfig": {"featureFlags": {"readOnlyModeEnabled": False}}}


# create_data_product


def test_derived_urn_is_stable_and_scoped():
    first = _derived_urn(DOMAIN, None, "Customer 360", 0)
    assert first == _derived_urn(DOMAIN, None, "Customer 360", 0)
    assert first.startswith("urn:li:dataProduct:")
    assert first != _derived_urn("urn:li:domain:finance", None, "Customer 360", 0)
    assert first != _derived_urn(DOMAIN, PARENT_PRODUCT, "Customer 360", 0)
    assert first != _derived_urn(DOMAIN, None, "Customer 360", 1)


def test_create_data_product_creates_with_derived_id():
    urn = _derived_urn(DOMAIN, None, "Customer 360", 0)
    fake = FakeGraph(
        {
            "getDomain": DOMAIN_EXISTS,
            "getDataProduct": _products({}),
            "findDataProducts": NO_SEARCH_HITS,
            "createDataProduct": {"createDataProduct": {"urn": urn}},
        }
    )

    result = _run(
        fake,
        create_data_product,
        domain_urn=DOMAIN,
        name="Customer 360",
        description="All about customers",
    )

    assert result == {"success": True, "data_product_urn": urn, "created": True}
    assert fake.variables_of("createDataProduct") == {
        "input": {
            "id": urn[len("urn:li:dataProduct:") :],
            "domainUrn": DOMAIN,
            "properties": {
                "name": "Customer 360",
                "description": "All about customers",
            },
        }
    }
    assert fake.variables_of("findDataProducts")["domainUrn"] == DOMAIN


def test_create_data_product_retry_returns_existing():
    urn = _derived_urn(DOMAIN, None, "Customer 360", 0)
    fake = FakeGraph(
        {
            "getDomain": DOMAIN_EXISTS,
            "getDataProduct": _products({urn: _product_entity(urn, "Customer 360")}),
        }
    )

    result = _run(
        fake,
        create_data_product,
        domain_urn=DOMAIN,
        name="Customer 360",
        description="ignored",
    )

    assert result["data_product_urn"] == urn
    assert result["created"] is False
    assert "description was not applied" in result["note"]
    assert "createDataProduct" not in fake.ops()


def test_create_data_product_returns_sibling_with_other_id():
    existing = "urn:li:dataProduct:made-in-the-ui"
    fake = FakeGraph(
        {
            "getDomain": DOMAIN_EXISTS,
            "getDataProduct": _products({}),
            "findDataProducts": {
                "searchAcrossEntities": {
                    "searchResults": [
                        {
                            "entity": _product_entity(
                                "urn:li:dataProduct:x", "Customer 360 v2"
                            )
                        },
                        {
                            "entity": _product_entity(
                                "urn:li:dataProduct:y",
                                "Customer 360",
                                parent=PARENT_PRODUCT,
                            )
                        },
                        {
                            "entity": _product_entity(
                                "urn:li:dataProduct:z",
                                "Customer 360",
                                domain="urn:li:domain:other",
                            )
                        },
                        {"entity": _product_entity(existing, "Customer 360")},
                    ]
                }
            },
        }
    )

    result = _run(fake, create_data_product, domain_urn=DOMAIN, name="Customer 360")

    assert result == {"success": True, "data_product_urn": existing, "created": False}
    assert "createDataProduct" not in fake.ops()


def test_create_data_product_with_parent():
    urn = _derived_urn(DOMAIN, PARENT_PRODUCT, "Child", 0)
    fake = FakeGraph(
        {
            "getDomain": DOMAIN_EXISTS,
            "getDataProduct": _products(
                {PARENT_PRODUCT: _product_entity(PARENT_PRODUCT, "Parent")}
            ),
            "findDataProducts": NO_SEARCH_HITS,
            "createDataProduct": {"createDataProduct": {"urn": urn}},
        }
    )

    result = _run(
        fake,
        create_data_product,
        domain_urn=DOMAIN,
        name="Child",
        parent_data_product_urn=PARENT_PRODUCT,
    )

    assert result["data_product_urn"] == urn
    properties = fake.variables_of("createDataProduct")["input"]["properties"]
    assert properties == {"name": "Child", "parentDataProduct": PARENT_PRODUCT}


def test_create_data_product_with_parent_on_server_without_nesting():
    """Older servers lack parentDataProduct: the lookup falls back, and the tool refuses."""

    def get_data_product(query: str, variables: dict) -> dict:
        if any(
            "parentDataProduct" in line and not line.lstrip().startswith("#")
            for line in query.splitlines()
        ):
            raise Exception(
                "Validation error (FieldUndefined@[entity/properties/parentDataProduct])"
            )
        return {
            "entity": _product_entity(PARENT_PRODUCT, "Parent", nested_supported=False)
        }

    fake = FakeGraph({"getDomain": DOMAIN_EXISTS, "getDataProduct": get_data_product})

    with pytest.raises(ValueError, match="1.8.0"):
        _run(
            fake,
            create_data_product,
            domain_urn=DOMAIN,
            name="Child",
            parent_data_product_urn=PARENT_PRODUCT,
        )
    assert "createDataProduct" not in fake.ops()
    # The first lookup failed on the unknown field and was retried without it.
    assert fake.ops().count("getDataProduct") == 2


def test_create_data_product_without_parent_on_older_server():
    urn = _derived_urn(DOMAIN, None, "Customer 360", 0)
    fake = FakeGraph(
        {
            "getDomain": DOMAIN_EXISTS,
            "getDataProduct": _products({}),
            "findDataProducts": {
                "searchAcrossEntities": {
                    "searchResults": [
                        {
                            "entity": _product_entity(
                                "urn:li:dataProduct:old",
                                "Customer 360",
                                nested_supported=False,
                            )
                        }
                    ]
                }
            },
        }
    )

    result = _run(fake, create_data_product, domain_urn=DOMAIN, name="Customer 360")

    assert result["data_product_urn"] == "urn:li:dataProduct:old"
    assert result["created"] is False
    assert urn != result["data_product_urn"]


def test_create_data_product_id_taken_returns_it():
    urn = _derived_urn(DOMAIN, None, "Customer 360", 0)
    reads = iter([None, _product_entity(urn, "Customer 360")])
    fake = FakeGraph(
        {
            "getDomain": DOMAIN_EXISTS,
            "getDataProduct": lambda q, v: {"entity": next(reads)},
            "findDataProducts": NO_SEARCH_HITS,
            "createDataProduct": Exception("This Data product already exists!"),
        }
    )

    result = _run(fake, create_data_product, domain_urn=DOMAIN, name="Customer 360")

    assert result == {"success": True, "data_product_urn": urn, "created": False}


def test_create_data_product_other_errors_raise():
    fake = FakeGraph(
        {
            "getDomain": DOMAIN_EXISTS,
            "getDataProduct": _products({}),
            "findDataProducts": NO_SEARCH_HITS,
            "createDataProduct": Exception("Unauthorized to perform this action"),
        }
    )
    with pytest.raises(RuntimeError, match="Unauthorized"):
        _run(fake, create_data_product, domain_urn=DOMAIN, name="Customer 360")


def test_create_data_product_missing_domain():
    fake = FakeGraph({"getDomain": {"entity": None}})
    with pytest.raises(ValueError, match="Domain URN does not exist"):
        _run(fake, create_data_product, domain_urn=DOMAIN, name="Customer 360")


def test_create_data_product_missing_parent():
    fake = FakeGraph({"getDomain": DOMAIN_EXISTS, "getDataProduct": _products({})})
    with pytest.raises(ValueError, match="Data product does not exist"):
        _run(
            fake,
            create_data_product,
            domain_urn=DOMAIN,
            name="Child",
            parent_data_product_urn=PARENT_PRODUCT,
        )


@pytest.mark.parametrize(
    ("kwargs", "match"),
    [
        ({"domain_urn": DOMAIN, "name": " "}, "name cannot be empty"),
        ({"domain_urn": "urn:li:tag:x", "name": "X"}, "must be a domain URN"),
    ],
)
def test_create_data_product_input_validation(kwargs, match):
    fake = FakeGraph({})
    with pytest.raises(ValueError, match=match):
        _run(fake, create_data_product, **kwargs)
    assert fake.calls == []


# add_assets_to_data_product


def _membership_fake(
    members: Dict[str, List[str]], settings: Handler, **mutations: Handler
) -> FakeGraph:
    return FakeGraph(
        {
            "getDataProduct": _products({PRODUCT: _product_entity(PRODUCT, "C360")}),
            "getDataProductMemberships": _memberships(members),
            "getDataProductSettings": settings,
            **mutations,
        }
    )


def test_add_assets_with_multiple_data_products_allowed():
    fake = _membership_fake(
        {DS_A: [OTHER_PRODUCT], DS_B: [PRODUCT]},
        _settings(True),
        batchAddToDataProducts={"batchAddToDataProducts": True},
    )

    result = _run(
        fake,
        add_assets_to_data_product,
        data_product_urn=PRODUCT,
        entity_urns=[DS_A, DS_B, DS_A],
    )

    assert result["success"] is True
    assert result["added"] == [DS_A]
    assert result["already_present"] == [DS_B]
    assert result["replaced_existing"] is False
    assert fake.variables_of("batchAddToDataProducts") == {
        "input": {"dataProductUrns": [PRODUCT], "resourceUrns": [DS_A]}
    }
    assert "batchSetDataProduct" not in fake.ops()


def test_add_assets_with_one_data_product_per_asset_replaces():
    fake = _membership_fake(
        {DS_A: [OTHER_PRODUCT], DS_B: []},
        _settings(False),
        batchSetDataProduct={"batchSetDataProduct": True},
    )

    result = _run(
        fake,
        add_assets_to_data_product,
        data_product_urn=PRODUCT,
        entity_urns=[DS_A, DS_B],
    )

    assert result["added"] == [DS_A, DS_B]
    assert result["already_present"] == []
    assert result["replaced_existing"] is True
    # Only DS_A was in another data product; the message names it alone.
    moved_part = result["message"].split("moved out", 1)[1]
    assert DS_A in moved_part
    assert DS_B not in moved_part
    assert fake.variables_of("batchSetDataProduct") == {
        "input": {"dataProductUrn": PRODUCT, "resourceUrns": [DS_A, DS_B]}
    }
    assert "batchAddToDataProducts" not in fake.ops()


def test_add_assets_on_server_without_the_flag_uses_set():
    fake = _membership_fake(
        {DS_A: []},
        _settings_on_server_without_flag,
        batchSetDataProduct={"batchSetDataProduct": True},
    )

    result = _run(
        fake, add_assets_to_data_product, data_product_urn=PRODUCT, entity_urns=[DS_A]
    )

    assert result["added"] == [DS_A]
    # The flag reports the mode that ran, not whether this asset had another
    # data product (DS_A had none).
    assert result["replaced_existing"] is True
    assert "moved out" not in result["message"]
    assert fake.ops().count("getDataProductSettings") == 2
    assert "batchSetDataProduct" in fake.ops()
    assert "batchAddToDataProducts" not in fake.ops()


def test_add_assets_single_mode_reports_mode_even_without_previous_products():
    fake = _membership_fake(
        {DS_A: [], DS_B: []},
        _settings(False),
        batchSetDataProduct={"batchSetDataProduct": True},
    )

    result = _run(
        fake,
        add_assets_to_data_product,
        data_product_urn=PRODUCT,
        entity_urns=[DS_A, DS_B],
    )

    assert result["added"] == [DS_A, DS_B]
    assert result["replaced_existing"] is True


def test_add_assets_single_mode_nothing_added_is_not_replaced():
    fake = _membership_fake({DS_A: [PRODUCT]}, _settings(False))

    result = _run(
        fake, add_assets_to_data_product, data_product_urn=PRODUCT, entity_urns=[DS_A]
    )

    assert result["added"] == []
    assert result["replaced_existing"] is False
    assert "batchSetDataProduct" not in fake.ops()


def test_add_assets_all_already_present_changes_nothing():
    fake = _membership_fake(
        {DS_A: [PRODUCT], DS_B: [PRODUCT, OTHER_PRODUCT]}, _settings(True)
    )

    result = _run(
        fake,
        add_assets_to_data_product,
        data_product_urn=PRODUCT,
        entity_urns=[DS_A, DS_B],
    )

    assert result["added"] == []
    assert result["already_present"] == [DS_A, DS_B]
    assert result["replaced_existing"] is False
    assert fake.ops() == ["getDataProduct", "getDataProductMemberships"]


def test_add_assets_rejects_unknown_assets():
    fake = _membership_fake({DS_A: []}, _settings(True))
    with pytest.raises(ValueError, match="do not exist"):
        _run(
            fake,
            add_assets_to_data_product,
            data_product_urn=PRODUCT,
            entity_urns=[DS_A, DS_C],
        )
    assert "batchAddToDataProducts" not in fake.ops()


def test_add_assets_rejects_missing_data_product():
    fake = FakeGraph({"getDataProduct": _products({})})
    with pytest.raises(ValueError, match="Data product does not exist"):
        _run(
            fake,
            add_assets_to_data_product,
            data_product_urn=PRODUCT,
            entity_urns=[DS_A],
        )


@pytest.mark.parametrize(
    ("kwargs", "match"),
    [
        (
            {"data_product_urn": "urn:li:domain:x", "entity_urns": [DS_A]},
            "data product URN",
        ),
        (
            {"data_product_urn": PRODUCT, "entity_urns": []},
            "entity_urns cannot be empty",
        ),
    ],
)
def test_add_assets_input_validation(kwargs, match):
    fake = FakeGraph(
        {"getDataProduct": _products({PRODUCT: _product_entity(PRODUCT, "C360")})}
    )
    with pytest.raises(ValueError, match=match):
        _run(fake, add_assets_to_data_product, **kwargs)


def test_add_assets_mutation_returning_false_raises():
    fake = _membership_fake(
        {DS_A: []},
        _settings(True),
        batchAddToDataProducts={"batchAddToDataProducts": False},
    )
    with pytest.raises(RuntimeError, match="returned false"):
        _run(
            fake,
            add_assets_to_data_product,
            data_product_urn=PRODUCT,
            entity_urns=[DS_A],
        )


# remove_assets_from_data_product


def test_remove_assets_with_multiple_data_products_allowed():
    fake = _membership_fake(
        {DS_A: [PRODUCT, OTHER_PRODUCT], DS_B: [OTHER_PRODUCT]},
        _settings(True),
        batchRemoveFromDataProducts={"batchRemoveFromDataProducts": True},
    )

    result = _run(
        fake,
        remove_assets_from_data_product,
        data_product_urn=PRODUCT,
        entity_urns=[DS_A, DS_B, DS_C],
    )

    assert result["success"] is True
    assert result["removed"] == [DS_A]
    assert result["not_in_data_product"] == [DS_B, DS_C]
    assert fake.variables_of("batchRemoveFromDataProducts") == {
        "input": {"dataProductUrns": [PRODUCT], "resourceUrns": [DS_A]}
    }
    assert "batchSetDataProduct" not in fake.ops()


def test_remove_assets_with_one_data_product_per_asset_unsets():
    fake = _membership_fake(
        {DS_A: [PRODUCT], DS_B: []},
        _settings_on_server_without_flag,
        batchSetDataProduct={"batchSetDataProduct": True},
    )

    result = _run(
        fake,
        remove_assets_from_data_product,
        data_product_urn=PRODUCT,
        entity_urns=[DS_A, DS_B],
    )

    assert result["removed"] == [DS_A]
    assert result["not_in_data_product"] == [DS_B]
    assert fake.variables_of("batchSetDataProduct") == {
        "input": {"dataProductUrn": None, "resourceUrns": [DS_A]}
    }


def test_remove_assets_single_mode_refuses_to_drop_other_data_products():
    fake = _membership_fake(
        {DS_A: [PRODUCT, OTHER_PRODUCT]},
        _settings(False),
        batchSetDataProduct={"batchSetDataProduct": True},
    )

    with pytest.raises(RuntimeError, match="other data products"):
        _run(
            fake,
            remove_assets_from_data_product,
            data_product_urn=PRODUCT,
            entity_urns=[DS_A],
        )
    assert "batchSetDataProduct" not in fake.ops()


def test_remove_assets_none_in_data_product_changes_nothing():
    fake = _membership_fake({DS_A: [OTHER_PRODUCT]}, _settings(True))

    result = _run(
        fake,
        remove_assets_from_data_product,
        data_product_urn=PRODUCT,
        entity_urns=[DS_A],
    )

    assert result["removed"] == []
    assert result["not_in_data_product"] == [DS_A]
    assert fake.ops() == ["getDataProduct", "getDataProductMemberships"]
