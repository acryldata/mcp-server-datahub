"""Tests for the data product tools."""

from typing import Any, Callable, Dict, List, Optional, Sequence, Union
from unittest.mock import MagicMock, patch

import pytest
from datahub.metadata.schema_classes import (
    DataProductAssociationClass,
    DataProductPropertiesClass,
    DomainsClass,
    StatusClass,
)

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


class Product:
    """A data product as its aspects record it."""

    def __init__(
        self,
        name: str,
        domain: Optional[str] = DOMAIN,
        parent: Optional[str] = None,
        assets: Sequence[str] = (),
        removed: bool = False,
    ) -> None:
        self.removed = removed
        self.name = name
        self.domain = domain
        self.parent = parent
        self.assets = list(assets)

    def aspect(self, aspect_type: type) -> Any:
        if aspect_type is StatusClass:
            return StatusClass(removed=self.removed)
        if aspect_type is DataProductPropertiesClass:
            return DataProductPropertiesClass(
                name=self.name,
                parentDataProduct=self.parent,
                assets=[
                    DataProductAssociationClass(destinationUrn=urn)
                    for urn in self.assets
                ],
            )
        assert aspect_type is DomainsClass
        return DomainsClass(domains=[self.domain]) if self.domain else None


class FakeGraph:
    """Answers execute_graphql by operation name and get_aspect from ``products``.

    Handlers that are callables get (query, variables), so a test can tell the
    query execute_graphql sent with #[NEWER_GMS] lines on from its fallback.
    ``products`` maps a URN to a Product, or to a callable returning one (or None)
    so a test can change what later reads see.
    """

    def __init__(
        self,
        handlers: Dict[str, Handler],
        products: Optional[Dict[str, Any]] = None,
        deleted: Sequence[str] = (),
    ) -> None:
        self.handlers = handlers
        self.products = products or {}
        self.deleted = set(deleted)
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

    def get_aspect(self, urn: str, aspect_type: type) -> Any:
        if aspect_type is StatusClass and urn not in self.products:
            # Domains: live unless listed in ``deleted``.
            return StatusClass(removed=urn in self.deleted)
        product = self.products.get(urn)
        if callable(product):
            product = product()
        return product.aspect(aspect_type) if product is not None else None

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
    client._graph.get_aspect.side_effect = fake.get_aspect
    with patch(
        "datahub_integrations.mcp.graphql_helpers.get_datahub_client",
        return_value=client,
    ):
        return fn(**kwargs)


DOMAIN_EXISTS = {
    "entity": {"urn": DOMAIN, "type": "DOMAIN", "properties": {"name": "Marketing"}}
}
NO_SEARCH_HITS = {"searchAcrossEntities": {"searchResults": []}}


def _hits(*hits: tuple) -> dict:
    """findDataProducts response with (urn, name) hits."""
    return {
        "searchAcrossEntities": {
            "searchResults": [
                {"entity": {"urn": urn, "properties": {"name": name}}}
                for urn, name in hits
            ]
        }
    }


def _probe(nested_supported: bool) -> Callable[[str, dict], dict]:
    """getDataProduct handler, used to tell whether the server has nested data products.

    A server without them rejects the tagged parentDataProduct line, and
    execute_graphql retries without it.
    """

    def handler(query: str, variables: dict) -> dict:
        tagged_line_sent = any(
            "parentDataProduct" in line and not line.lstrip().startswith("#")
            for line in query.splitlines()
        )
        if tagged_line_sent and not nested_supported:
            raise Exception(
                "Validation error (FieldUndefined@[entity/properties/parentDataProduct])"
            )
        properties: dict = {"name": "Parent"}
        if nested_supported:
            properties["parentDataProduct"] = None
        return {
            "entity": {
                "urn": variables["urn"],
                "type": "DATA_PRODUCT",
                "properties": properties,
            }
        }

    return handler


def _memberships(members: Dict[str, List[str]]) -> Callable[[str, dict], dict]:
    """getDataProductMemberships handler: asset -> data products from the
    relationship index. Unknown assets are null."""

    def handler(query: str, variables: dict) -> dict:
        entities: List[Optional[dict]] = []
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
        {"getDomain": DOMAIN_EXISTS}, products={urn: Product("Customer 360")}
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
            "findDataProducts": _hits(
                ("urn:li:dataProduct:x", "Customer 360 v2"),
                ("urn:li:dataProduct:y", "Customer 360"),
                ("urn:li:dataProduct:z", "Customer 360"),
                (existing, "Customer 360"),
            ),
        },
        products={
            "urn:li:dataProduct:x": Product("Customer 360 v2"),
            "urn:li:dataProduct:y": Product("Customer 360", parent=PARENT_PRODUCT),
            "urn:li:dataProduct:z": Product("Customer 360", domain="urn:li:domain:o"),
            existing: Product("Customer 360"),
        },
    )

    result = _run(fake, create_data_product, domain_urn=DOMAIN, name="Customer 360")

    assert result == {"success": True, "data_product_urn": existing, "created": False}
    assert "createDataProduct" not in fake.ops()


def test_create_data_product_search_hit_confirmed_on_aspects():
    """A search hit whose aspects put it elsewhere (index lag) is not reused."""
    urn = _derived_urn(DOMAIN, None, "Customer 360", 0)
    moved = "urn:li:dataProduct:moved-away"
    fake = FakeGraph(
        {
            "getDomain": DOMAIN_EXISTS,
            "findDataProducts": _hits((moved, "Customer 360")),
            "createDataProduct": {"createDataProduct": {"urn": urn}},
        },
        products={moved: Product("Customer 360", domain="urn:li:domain:finance")},
    )

    result = _run(fake, create_data_product, domain_urn=DOMAIN, name="Customer 360")

    assert result["created"] is True
    assert result["data_product_urn"] == urn


def test_create_data_product_with_parent():
    urn = _derived_urn(DOMAIN, PARENT_PRODUCT, "Child", 0)
    fake = FakeGraph(
        {
            "getDomain": DOMAIN_EXISTS,
            "getDataProduct": _probe(nested_supported=True),
            "findDataProducts": NO_SEARCH_HITS,
            "createDataProduct": {"createDataProduct": {"urn": urn}},
        },
        products={PARENT_PRODUCT: Product("Parent")},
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
    """Older servers lack parentDataProduct: the probe falls back, and the tool refuses."""
    fake = FakeGraph(
        {"getDomain": DOMAIN_EXISTS, "getDataProduct": _probe(nested_supported=False)},
        products={PARENT_PRODUCT: Product("Parent")},
    )

    with pytest.raises(ValueError, match="1.8.0"):
        _run(
            fake,
            create_data_product,
            domain_urn=DOMAIN,
            name="Child",
            parent_data_product_urn=PARENT_PRODUCT,
        )
    assert "createDataProduct" not in fake.ops()
    # The first probe failed on the unknown field and was retried without it.
    assert fake.ops().count("getDataProduct") == 2


def _create_child_failing_with(error: str) -> FakeGraph:
    return FakeGraph(
        {
            "getDomain": DOMAIN_EXISTS,
            "getDataProduct": _probe(nested_supported=True),
            "findDataProducts": NO_SEARCH_HITS,
            "createDataProduct": Exception(error),
        },
        products={PARENT_PRODUCT: Product("Parent")},
    )


def test_create_data_product_unknown_parent_field_means_old_server():
    fake = _create_child_failing_with(
        "Validation error (WrongType@[createDataProduct]) : argument 'input.properties' "
        "with value 'ObjectValue{...}' contains a field not in "
        "'CreateDataProductPropertiesInput': 'parentDataProduct'"
    )
    with pytest.raises(ValueError, match="1.8.0"):
        _run(
            fake,
            create_data_product,
            domain_urn=DOMAIN,
            name="Child",
            parent_data_product_urn=PARENT_PRODUCT,
        )


@pytest.mark.parametrize(
    "error",
    [
        # The resolver repeats the whole input, parentDataProduct included, when
        # anything after validation fails.
        "Failed to create a new DataProduct from input {id=x, properties="
        "{name=Child, parentDataProduct=urn:li:dataProduct:parent}}",
        "Unauthorized to perform this action. Please contact your DataHub "
        "administrator. input: {parentDataProduct=urn:li:dataProduct:parent}",
    ],
)
def test_create_data_product_other_errors_mentioning_parent_are_surfaced(error):
    fake = _create_child_failing_with(error)
    with pytest.raises(RuntimeError) as excinfo:
        _run(
            fake,
            create_data_product,
            domain_urn=DOMAIN,
            name="Child",
            parent_data_product_urn=PARENT_PRODUCT,
        )
    assert "1.8.0" not in str(excinfo.value)
    assert error in str(excinfo.value)


def test_create_data_product_id_taken_returns_it():
    urn = _derived_urn(DOMAIN, None, "Customer 360", 0)
    # Free at the first read; an overlapping call makes it before our create.
    current: List[Optional[Product]] = [None]

    def created_late() -> Optional[Product]:
        return current[0]

    def create(query: str, variables: dict) -> dict:
        current[0] = Product("Customer 360")
        raise Exception("This Data product already exists!")

    fake = FakeGraph(
        {
            "getDomain": DOMAIN_EXISTS,
            "findDataProducts": NO_SEARCH_HITS,
            "createDataProduct": create,
        },
        products={urn: created_late},
    )

    result = _run(fake, create_data_product, domain_urn=DOMAIN, name="Customer 360")

    assert result == {"success": True, "data_product_urn": urn, "created": False}


def test_create_data_product_other_errors_raise():
    fake = FakeGraph(
        {
            "getDomain": DOMAIN_EXISTS,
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
    fake = FakeGraph({"getDomain": DOMAIN_EXISTS})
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
    members: Dict[str, List[str]],
    settings: Handler,
    assets: Sequence[str] = (),
    product: Any = None,
    **mutations: Handler,
) -> FakeGraph:
    """``assets`` is what PRODUCT's own aspect holds; ``members`` is the
    relationship index, which may disagree with it."""
    return FakeGraph(
        {
            "getDataProductMemberships": _memberships(members),
            "getDataProductSettings": settings,
            **mutations,
        },
        products={PRODUCT: product or Product("C360", assets=assets)},
    )


def test_add_assets_with_multiple_data_products_allowed():
    fake = _membership_fake(
        {DS_A: [OTHER_PRODUCT], DS_B: [PRODUCT]},
        _settings(True),
        assets=[DS_B],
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


def test_add_assets_already_present_comes_from_the_products_own_assets():
    """The relationship index lags: DS_A is in the aspect but has no edge yet."""
    fake = _membership_fake({DS_A: []}, _settings(True), assets=[DS_A])

    result = _run(
        fake, add_assets_to_data_product, data_product_urn=PRODUCT, entity_urns=[DS_A]
    )

    assert result["added"] == []
    assert result["already_present"] == [DS_A]
    assert "batchAddToDataProducts" not in fake.ops()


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
    fake = _membership_fake({DS_A: [PRODUCT]}, _settings(False), assets=[DS_A])

    result = _run(
        fake, add_assets_to_data_product, data_product_urn=PRODUCT, entity_urns=[DS_A]
    )

    assert result["added"] == []
    assert result["replaced_existing"] is False
    assert "batchSetDataProduct" not in fake.ops()


def test_add_assets_all_already_present_changes_nothing():
    fake = _membership_fake(
        {DS_A: [PRODUCT], DS_B: [PRODUCT, OTHER_PRODUCT]},
        _settings(True),
        assets=[DS_A, DS_B],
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
    assert fake.ops() == ["getDataProductMemberships"]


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
    fake = FakeGraph({})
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
    fake = FakeGraph({}, products={PRODUCT: Product("C360")})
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
        assets=[DS_A],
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


def _product_emptied_by_unset(assets: List[str], removable: List[str]) -> tuple:
    """A data product whose assets lose ``removable`` once batchSetDataProduct runs."""
    state = {"assets": list(assets)}

    def unset(query: str, variables: dict) -> dict:
        targets = variables["input"]["resourceUrns"]
        state["assets"] = [
            a for a in state["assets"] if not (a in targets and a in removable)
        ]
        return {"batchSetDataProduct": True}

    return (lambda: Product("C360", assets=state["assets"])), unset


def test_remove_assets_with_one_data_product_per_asset_unsets():
    product, unset = _product_emptied_by_unset([DS_A], removable=[DS_A])
    fake = _membership_fake(
        {DS_A: [PRODUCT], DS_B: []},
        _settings_on_server_without_flag,
        product=product,
        batchSetDataProduct=unset,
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


def test_remove_assets_membership_comes_from_the_products_own_assets():
    """DS_A is in the aspect but the relationship index has no edge for it yet."""
    fake = _membership_fake(
        {DS_A: []},
        _settings(True),
        assets=[DS_A],
        batchRemoveFromDataProducts={"batchRemoveFromDataProducts": True},
    )

    result = _run(
        fake,
        remove_assets_from_data_product,
        data_product_urn=PRODUCT,
        entity_urns=[DS_A],
    )

    assert result["removed"] == [DS_A]
    assert result["not_in_data_product"] == []


def test_remove_assets_single_mode_reports_assets_the_unset_missed():
    """The unset follows lagging edges and reports success; DS_B stays in the aspect."""
    product, unset = _product_emptied_by_unset([DS_A, DS_B], removable=[DS_A])
    fake = _membership_fake(
        {DS_A: [PRODUCT], DS_B: []},
        _settings(False),
        product=product,
        batchSetDataProduct=unset,
    )

    with pytest.raises(RuntimeError) as excinfo:
        _run(
            fake,
            remove_assets_from_data_product,
            data_product_urn=PRODUCT,
            entity_urns=[DS_A, DS_B],
        )
    message = str(excinfo.value)
    assert f"{DS_B} is still in {PRODUCT}" in message
    assert f"({DS_A} removed)" in message
    assert "again is safe" in message


def test_remove_assets_single_mode_refuses_to_drop_other_data_products():
    fake = _membership_fake(
        {DS_A: [PRODUCT, OTHER_PRODUCT]},
        _settings(False),
        assets=[DS_A],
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
    assert fake.ops() == []


# Soft-deleted data products and domains keep their aspects; only status says
# they are gone.


def test_create_data_product_skips_soft_deleted_product_at_derived_id():
    slot0 = _derived_urn(DOMAIN, None, "Customer 360", 0)
    slot1 = _derived_urn(DOMAIN, None, "Customer 360", 1)
    fake = FakeGraph(
        {
            "getDomain": DOMAIN_EXISTS,
            "findDataProducts": NO_SEARCH_HITS,
            "createDataProduct": {"createDataProduct": {"urn": slot1}},
        },
        products={slot0: Product("Customer 360", removed=True)},
    )

    result = _run(fake, create_data_product, domain_urn=DOMAIN, name="Customer 360")

    assert result == {"success": True, "data_product_urn": slot1, "created": True}
    assert (
        fake.variables_of("createDataProduct")["input"]["id"]
        == slot1[len("urn:li:dataProduct:") :]
    )


def test_create_data_product_ignores_soft_deleted_sibling():
    urn = _derived_urn(DOMAIN, None, "Customer 360", 0)
    deleted_sibling = "urn:li:dataProduct:deleted-in-the-ui"
    fake = FakeGraph(
        {
            "getDomain": DOMAIN_EXISTS,
            "findDataProducts": _hits((deleted_sibling, "Customer 360")),
            "createDataProduct": {"createDataProduct": {"urn": urn}},
        },
        products={deleted_sibling: Product("Customer 360", removed=True)},
    )

    result = _run(fake, create_data_product, domain_urn=DOMAIN, name="Customer 360")

    assert result["created"] is True
    assert result["data_product_urn"] == urn


def test_create_data_product_rejects_soft_deleted_domain():
    fake = FakeGraph({"getDomain": DOMAIN_EXISTS}, deleted=[DOMAIN])

    with pytest.raises(ValueError, match="has been deleted"):
        _run(fake, create_data_product, domain_urn=DOMAIN, name="Customer 360")
    assert "createDataProduct" not in fake.ops()


def test_create_data_product_rejects_soft_deleted_parent():
    fake = FakeGraph(
        {"getDomain": DOMAIN_EXISTS, "getDataProduct": _probe(nested_supported=True)},
        products={PARENT_PRODUCT: Product("Parent", removed=True)},
    )

    with pytest.raises(ValueError, match="has been deleted"):
        _run(
            fake,
            create_data_product,
            domain_urn=DOMAIN,
            name="Child",
            parent_data_product_urn=PARENT_PRODUCT,
        )
    assert "createDataProduct" not in fake.ops()


@pytest.mark.parametrize(
    "tool", [add_assets_to_data_product, remove_assets_from_data_product]
)
def test_asset_tools_reject_soft_deleted_data_product(tool):
    fake = _membership_fake(
        {DS_A: [PRODUCT]},
        _settings(True),
        product=Product("C360", assets=[DS_A], removed=True),
    )

    with pytest.raises(ValueError, match="has been deleted"):
        _run(fake, tool, data_product_urn=PRODUCT, entity_urns=[DS_A])
    assert fake.ops() == []
