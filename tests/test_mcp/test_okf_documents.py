"""OKF document fields and filters in the agent tools.

Documents ingested with OKF frontmatter carry an okfProperties aspect. Agents
should see it on search results and get_entities, and filter on it with the
okf_* aliases, which match case-insensitively.
"""

import json
from unittest.mock import Mock, patch

import pytest
from datahub.sdk.search_client import compile_filters

from datahub_integrations.mcp import graphql_helpers
from datahub_integrations.mcp.mcp_server import (
    async_background,
    get_entities,
    search_documents,
    with_datahub_client,
)
from datahub_integrations.mcp.search_filter_parser import (
    FILTER_DOCS,
    parse_filter_string,
)
from datahub_integrations.mcp.tool_context import ToolContext
from datahub_integrations.mcp.view_preference import NoView

OKF_SELECTION = (
    "type",
    "status",
    "conceptId",
    "declaredId",
    "description",
    "staleAfter",
    "location",
    "rootPath",
    "okfVersion",
    "frontmatter",
)


def _rules(filter_string: str) -> list[list[dict]]:
    """Compile a filter string into its OR-of-AND rules, minus the soft-delete rule."""
    _, or_filters = compile_filters(parse_filter_string(filter_string))
    assert or_filters is not None
    return [
        [rule for rule in clause["and"] if rule["field"] != "removed"]
        for clause in or_filters
    ]


# ---------------------------------------------------------------------------
# Filter aliases
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "alias, index_field",
    [
        ("okf_type", "okfType"),
        ("okf_status", "okfStatus"),
        ("okf_bundle", "okfBundleLocation"),
        ("okf_bundle_root", "okfBundleRootPath"),
    ],
)
def test_okf_alias_maps_to_index_field_case_insensitively(
    alias: str, index_field: str
) -> None:
    assert _rules(f"{alias} = Guide") == [
        [{"field": index_field, "condition": "IEQUAL", "values": ["Guide"]}]
    ]


def test_okf_alias_names_are_case_insensitive() -> None:
    assert _rules("OKF_Status = draft") == _rules("okf_status = draft")


def test_okf_id_matches_concept_id_or_declared_id() -> None:
    assert _rules("okf_id = guide:mau") == [
        [{"field": "okfConceptId", "condition": "IEQUAL", "values": ["guide:mau"]}],
        [{"field": "okfDeclaredId", "condition": "IEQUAL", "values": ["guide:mau"]}],
    ]


def test_okf_in_list_keeps_all_values() -> None:
    assert _rules("okf_status IN (draft, deprecated)") == [
        [
            {
                "field": "okfStatus",
                "condition": "IEQUAL",
                "values": ["draft", "deprecated"],
            }
        ]
    ]


@pytest.mark.parametrize("filter_string", ["okf_id != x", "NOT okf_id = x"])
def test_negated_okf_id_excludes_both_fields(filter_string: str) -> None:
    assert _rules(filter_string) == [
        [
            {
                "field": "okfConceptId",
                "condition": "IEQUAL",
                "values": ["x"],
                "negated": True,
            },
            {
                "field": "okfDeclaredId",
                "condition": "IEQUAL",
                "values": ["x"],
                "negated": True,
            },
        ]
    ]


_NO_STATUS = [
    {"field": "okfStatus", "condition": "EXISTS", "values": [], "negated": True},
    {"field": "okfConceptId", "condition": "EXISTS", "values": []},
]


def test_okf_status_stable_also_matches_okf_documents_without_status() -> None:
    # OKF treats a missing status as stable; requiring okfConceptId keeps
    # non-OKF documents out.
    assert _rules("okf_status = Stable") == [
        [{"field": "okfStatus", "condition": "IEQUAL", "values": ["Stable"]}],
        _NO_STATUS,
    ]
    assert _rules("okf_status IN (draft, stable)") == [
        [{"field": "okfStatus", "condition": "IEQUAL", "values": ["draft", "stable"]}],
        _NO_STATUS,
    ]
    assert _rules("okf_status = draft") == [
        [{"field": "okfStatus", "condition": "IEQUAL", "values": ["draft"]}]
    ]


@pytest.mark.parametrize(
    "filter_string", ["okf_status != stable", "NOT okf_status = stable"]
)
def test_negated_okf_status_stable_excludes_documents_without_status(
    filter_string: str,
) -> None:
    not_stable = {
        "field": "okfStatus",
        "condition": "IEQUAL",
        "values": ["stable"],
        "negated": True,
    }
    # An OKF document that declares a status other than stable: documents
    # without a status (stable by default) and non-OKF documents stay out.
    assert _rules(filter_string) == [
        [
            not_stable,
            {"field": "okfStatus", "condition": "EXISTS", "values": []},
            {"field": "okfConceptId", "condition": "EXISTS", "values": []},
        ]
    ]


def test_negated_group_with_multi_field_alias() -> None:
    assert _rules("NOT (okf_id = x OR okf_type = guide)") == [
        [
            {
                "field": f,
                "condition": "IEQUAL",
                "values": [v],
                "negated": True,
            }
            for f, v in (
                ("okfConceptId", "x"),
                ("okfDeclaredId", "x"),
                ("okfType", "guide"),
            )
        ]
    ]
    # NOT (A AND B) = NOT A OR NOT B, with A expanding to two fields.
    assert _rules("NOT (okf_id = x AND okf_type = guide)") == [
        [
            {
                "field": "okfConceptId",
                "condition": "IEQUAL",
                "values": ["x"],
                "negated": True,
            },
            {
                "field": "okfDeclaredId",
                "condition": "IEQUAL",
                "values": ["x"],
                "negated": True,
            },
        ],
        [
            {
                "field": "okfType",
                "condition": "IEQUAL",
                "values": ["guide"],
                "negated": True,
            }
        ],
    ]


def test_okf_alias_combines_with_other_filters() -> None:
    assert _rules("okf_type = guide AND okf_status = draft AND platform = github") == [
        [
            {"field": "okfType", "condition": "IEQUAL", "values": ["guide"]},
            {"field": "okfStatus", "condition": "IEQUAL", "values": ["draft"]},
            {
                "field": "platform.keyword",
                "condition": "EQUAL",
                "values": ["urn:li:dataPlatform:github"],
            },
        ]
    ]


def test_okf_id_exists_checks() -> None:
    assert _rules("okf_id IS NOT NULL") == [
        [{"field": "okfConceptId", "condition": "EXISTS", "values": []}],
        [{"field": "okfDeclaredId", "condition": "EXISTS", "values": []}],
    ]
    assert _rules("okf_id IS NULL") == [
        [
            {
                "field": "okfConceptId",
                "condition": "EXISTS",
                "values": [],
                "negated": True,
            },
            {
                "field": "okfDeclaredId",
                "condition": "EXISTS",
                "values": [],
                "negated": True,
            },
        ]
    ]


def test_okf_stale_after_supports_comparisons_and_null_checks() -> None:
    assert _rules("okf_stale_after < 1767225600000") == [
        [
            {
                "field": "okfStaleAfter",
                "condition": "LESS_THAN",
                "values": ["1767225600000"],
            }
        ]
    ]
    assert _rules("okf_stale_after IS NOT NULL") == [
        [{"field": "okfStaleAfter", "condition": "EXISTS", "values": []}]
    ]


def test_type_still_means_entity_type() -> None:
    """`type = guide` is an entity-type filter; the docs steer agents to okf_type."""
    entity_types, _ = compile_filters(parse_filter_string("type = document"))
    assert entity_types == ["DOCUMENT"]


@pytest.mark.parametrize("field", ["okf.domain", "okf.x-domain", "OKF.X-domain"])
def test_okf_extension_matches_both_key_spellings(field: str) -> None:
    assert _rules(f"{field} = finance") == [
        [
            {
                "field": "okfExtensions",
                "condition": "IEQUAL",
                "values": ["domain=finance", "x-domain=finance"],
            }
        ]
    ]


def test_okf_extension_in_list_and_nested_key() -> None:
    assert _rules('okf.audience IN (analysts, "analysts, engineers")') == [
        [
            {
                "field": "okfExtensions",
                "condition": "IEQUAL",
                "values": [
                    "audience=analysts",
                    "x-audience=analysts",
                    "audience=analysts, engineers",
                    "x-audience=analysts, engineers",
                ],
            }
        ]
    ]
    assert _rules("okf.x-team.lead = alice") == [
        [
            {
                "field": "okfExtensions",
                "condition": "IEQUAL",
                "values": ["team.lead=alice", "x-team.lead=alice"],
            }
        ]
    ]


@pytest.mark.parametrize(
    "filter_string", ["okf.domain != finance", "NOT okf.domain = finance"]
)
def test_negated_okf_extension(filter_string: str) -> None:
    assert _rules(filter_string) == [
        [
            {
                "field": "okfExtensions",
                "condition": "IEQUAL",
                "values": ["domain=finance", "x-domain=finance"],
                "negated": True,
            }
        ]
    ]


def test_okf_extension_null_checks_use_the_key_prefix() -> None:
    declared = {
        "field": "okfExtensions",
        "condition": "START_WITH",
        "values": ["domain=", "x-domain="],
    }
    assert _rules("okf.domain IS NOT NULL") == [[declared]]
    assert _rules("okf.x-domain IS NULL") == [[{**declared, "negated": True}]]


def test_okf_extension_combines_with_other_okf_fields() -> None:
    assert _rules("okf.domain = finance AND okf_type = guide") == [
        [
            {
                "field": "okfExtensions",
                "condition": "IEQUAL",
                "values": ["domain=finance", "x-domain=finance"],
            },
            {"field": "okfType", "condition": "IEQUAL", "values": ["guide"]},
        ]
    ]


@pytest.mark.parametrize(
    "filter_string", ["okf.priority > 2", "okf. = x", "okf.x- = x"]
)
def test_okf_extension_rejects_unsupported_forms(filter_string: str) -> None:
    with pytest.raises(ValueError):
        parse_filter_string(filter_string)


def test_filter_docs_describe_okf_aliases() -> None:
    for alias in (
        "okf_type",
        "okf_status",
        "okf_bundle",
        "okf_bundle_root",
        "okf_id",
        "okf_stale_after",
    ):
        assert alias in FILTER_DOCS
    assert "okf.<key>" in FILTER_DOCS
    assert "ENTITY type" in FILTER_DOCS


# ---------------------------------------------------------------------------
# GraphQL selections
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "gql_file",
    ["document_search.gql", "document_semantic_search.gql", "document_okf.gql"],
)
def test_gql_selects_okf_properties(gql_file: str) -> None:
    lines = (graphql_helpers.GQL_DIR / gql_file).read_text().splitlines()
    first = next(i for i, line in enumerate(lines) if "okfProperties {" in line)
    block, depth = [], 0
    for line in lines[first:]:
        block.append(line)
        depth += line.count("{") - line.count("}")
        if depth == 0:
            break
    assert {line.split()[0] for line in block} >= set(OKF_SELECTION)
    # okfProperties arrived after Document: every line of it is tagged so a
    # server without it falls back to the query without it instead of failing.
    assert all("#[NEWER_GMS]" in line for line in block)


def test_entity_details_does_not_select_okf_properties() -> None:
    """GetEntity must not depend on okfProperties: its fallback drops all Document arms."""
    src = (graphql_helpers.GQL_DIR / "entity_details.gql").read_text()
    assert "okfProperties" not in src


# ---------------------------------------------------------------------------
# Frontmatter shaping
# ---------------------------------------------------------------------------


def test_small_frontmatter_is_returned_as_an_object() -> None:
    response = {
        "entity": {
            "okfProperties": {
                "type": "Guide",
                "frontmatter": json.dumps({"id": "guide:mau", "type": "Guide"}),
            }
        }
    }
    graphql_helpers.cap_okf_frontmatter(response)
    assert response["entity"]["okfProperties"]["frontmatter"] == {
        "id": "guide:mau",
        "type": "Guide",
    }
    # Idempotent: a second pass leaves the object alone.
    graphql_helpers.cap_okf_frontmatter(response)
    assert response["entity"]["okfProperties"]["frontmatter"]["id"] == "guide:mau"


def test_large_frontmatter_is_omitted_with_a_note() -> None:
    big = json.dumps({"notes": "x" * (graphql_helpers.OKF_FRONTMATTER_CHAR_LIMIT + 1)})
    okf = {"type": "Guide", "frontmatter": big}
    graphql_helpers.cap_okf_frontmatter(
        {"searchResults": [{"entity": {"okfProperties": okf}}]}
    )
    assert "frontmatter" not in okf
    assert okf["type"] == "Guide"
    assert str(len(big)) in okf["frontmatterOmitted"]


def test_non_okf_document_gets_no_okf_fields() -> None:
    cleaned = graphql_helpers.clean_get_entities_response(
        {"urn": "urn:li:document:plain", "okfProperties": None}
    )
    assert "okfProperties" not in cleaned


# ---------------------------------------------------------------------------
# get_entities
# ---------------------------------------------------------------------------


@pytest.fixture
def mock_client():
    client = Mock()
    client._graph = Mock()
    client._graph.exists.return_value = True
    return client


@pytest.mark.anyio
async def test_get_entities_adds_okf_properties_for_documents(mock_client) -> None:
    urn = "urn:li:document:mau"
    okf = {
        "type": "Guide",
        "conceptId": "guides/mau",
        "declaredId": "guide:mau",
        "bundle": {"location": "https://github.com/example-org/analytics"},
        "frontmatter": json.dumps({"id": "guide:mau"}),
    }
    with (
        patch(
            "datahub_integrations.mcp.graphql_helpers.get_datahub_client",
            return_value=mock_client,
        ),
        patch("datahub_integrations.mcp.graphql_helpers.execute_graphql") as mock_gql,
    ):
        mock_gql.side_effect = [
            {"entity": {"urn": urn, "type": "DOCUMENT"}},
            {"entity": {"urn": urn, "okfProperties": okf}},
            {"entity": {}},
        ]
        result = await async_background(get_entities)(urn)

    operations = [call.kwargs["operation_name"] for call in mock_gql.call_args_list]
    assert operations[:2] == ["GetEntity", "GetDocumentOkfProperties"]
    assert result["okfProperties"]["conceptId"] == "guides/mau"
    assert result["okfProperties"]["frontmatter"] == {"id": "guide:mau"}


@pytest.mark.anyio
async def test_get_entities_survives_okf_lookup_failure(mock_client) -> None:
    urn = "urn:li:document:plain"
    with (
        patch(
            "datahub_integrations.mcp.graphql_helpers.get_datahub_client",
            return_value=mock_client,
        ),
        patch("datahub_integrations.mcp.graphql_helpers.execute_graphql") as mock_gql,
    ):
        mock_gql.side_effect = [
            {"entity": {"urn": urn, "type": "DOCUMENT"}},
            RuntimeError("boom"),
            {"entity": {}},
        ]
        result = await async_background(get_entities)(urn)

    assert result["urn"] == urn
    assert "okfProperties" not in result


@pytest.mark.anyio
async def test_get_entities_skips_okf_lookup_for_other_entities(mock_client) -> None:
    urn = "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.t,PROD)"
    with (
        patch(
            "datahub_integrations.mcp.graphql_helpers.get_datahub_client",
            return_value=mock_client,
        ),
        patch("datahub_integrations.mcp.graphql_helpers.execute_graphql") as mock_gql,
    ):
        mock_gql.side_effect = [{"entity": {"urn": urn}}, {"entity": {}}]
        await async_background(get_entities)(urn)

    operations = [call.kwargs["operation_name"] for call in mock_gql.call_args_list]
    assert "GetDocumentOkfProperties" not in operations


# ---------------------------------------------------------------------------
# search_documents
# ---------------------------------------------------------------------------

# Nulls, empty lists and empty objects are real frontmatter values; the
# response cleanup must not strip them from the parsed frontmatter.
FRONTMATTER = {
    "id": "guide:mau",
    "owner": None,
    "tags": [],
    "extra": {"reviewed": {}, "notes": None},
}


def _search_response(key: str) -> dict:
    return {
        key: {
            "start": 0,
            "count": 1,
            "total": 1,
            "searchResults": [
                {
                    "entity": {
                        "urn": "urn:li:document:mau",
                        "okfProperties": {
                            "type": "Guide",
                            "frontmatter": json.dumps(FRONTMATTER),
                        },
                    }
                }
            ],
            "facets": [],
        }
    }


@pytest.mark.anyio
async def test_keyword_and_hybrid_search_return_the_same_frontmatter(
    mock_client,
) -> None:
    def okf_of(result: dict) -> dict:
        return result["searchResults"][0]["entity"]["okfProperties"]

    with (
        with_datahub_client(mock_client, tool_context=ToolContext([NoView()])),
        patch("datahub_integrations.mcp.graphql_helpers.execute_graphql") as mock_gql,
    ):
        mock_gql.return_value = _search_response("searchAcrossEntities")
        keyword = await async_background(search_documents)(query="mau")

        mock_gql.side_effect = [
            _search_response("searchAcrossEntities"),
            _search_response("semanticSearchAcrossEntities"),
        ]
        hybrid = await async_background(search_documents)(
            query="mau", semantic_query="monthly active users"
        )

    assert okf_of(keyword)["frontmatter"] == FRONTMATTER
    assert okf_of(hybrid)["frontmatter"] == FRONTMATTER


def test_double_negation_cancels_out() -> None:
    assert _rules("NOT NOT okf_type = guide") == _rules("okf_type = guide")
