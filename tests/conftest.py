"""Test configuration with compatibility layer for cross-repo testing."""

import os
import sys
from pathlib import Path

import pytest

# === Compatibility Layer for Cross-Repo Testing ===
# This allows tests to use datahub_integrations imports in both repos
repo_root = Path(__file__).resolve().parents[1]

possible_locations = [
    # Integrations service structure
    repo_root / "src" / "datahub_integrations",
    # OSS structure
    repo_root / "src" / "mcp_server_datahub",
]

# Find which package structure exists
using_oss = False
for loc in possible_locations:
    if loc.exists() and loc.name == "mcp_server_datahub":
        using_oss = True
        break

# If in OSS repo, create datahub_integrations compatibility shim
if using_oss:
    import types

    # Create datahub_integrations package
    datahub_integrations = types.ModuleType("datahub_integrations")
    sys.modules["datahub_integrations"] = datahub_integrations

    # Create datahub_integrations.mcp submodule
    mcp_module = types.ModuleType("datahub_integrations.mcp")
    sys.modules["datahub_integrations.mcp"] = mcp_module
    datahub_integrations.mcp = mcp_module  # type: ignore[attr-defined]  # Dynamic attribute

    # Import and expose mcp_server
    from mcp_server_datahub import mcp_server

    mcp_module.mcp_server = mcp_server  # type: ignore[attr-defined]  # Dynamic attribute
    sys.modules["datahub_integrations.mcp.mcp_server"] = mcp_server

    # Import and expose document_tools_middleware
    from mcp_server_datahub import document_tools_middleware

    mcp_module.document_tools_middleware = document_tools_middleware  # type: ignore[attr-defined]
    sys.modules["datahub_integrations.mcp.document_tools_middleware"] = (
        document_tools_middleware
    )

    # Import and expose version_requirements
    from mcp_server_datahub import version_requirements

    mcp_module.version_requirements = version_requirements  # type: ignore[attr-defined]
    sys.modules["datahub_integrations.mcp.version_requirements"] = version_requirements

    # Import and expose graphql_helpers
    from mcp_server_datahub import graphql_helpers

    mcp_module.graphql_helpers = graphql_helpers  # type: ignore[attr-defined]
    sys.modules["datahub_integrations.mcp.graphql_helpers"] = graphql_helpers

    # Import and expose search_filter_parser
    from mcp_server_datahub import search_filter_parser

    mcp_module.search_filter_parser = search_filter_parser  # type: ignore[attr-defined]
    sys.modules["datahub_integrations.mcp.search_filter_parser"] = search_filter_parser

    # Import and expose tool_context
    from mcp_server_datahub import tool_context

    mcp_module.tool_context = tool_context  # type: ignore[attr-defined]
    sys.modules["datahub_integrations.mcp.tool_context"] = tool_context

    # Import and expose view_preference
    from mcp_server_datahub import view_preference

    mcp_module.view_preference = view_preference  # type: ignore[attr-defined]
    sys.modules["datahub_integrations.mcp.view_preference"] = view_preference

    # Import and expose search_flags
    from mcp_server_datahub import search_flags

    mcp_module.search_flags = search_flags  # type: ignore[attr-defined]
    sys.modules["datahub_integrations.mcp.search_flags"] = search_flags

    # Import and expose fastmcp_helpers
    from mcp_server_datahub import fastmcp_helpers

    mcp_module.fastmcp_helpers = fastmcp_helpers  # type: ignore[attr-defined]
    sys.modules["datahub_integrations.mcp.fastmcp_helpers"] = fastmcp_helpers

    # Import and expose arg_validation
    from mcp_server_datahub import arg_validation

    mcp_module.arg_validation = arg_validation  # type: ignore[attr-defined]
    sys.modules["datahub_integrations.mcp.arg_validation"] = arg_validation

    # Import and expose sub_entity_urls
    from mcp_server_datahub import sub_entity_urls

    mcp_module.sub_entity_urls = sub_entity_urls  # type: ignore[attr-defined]
    sys.modules["datahub_integrations.mcp.sub_entity_urls"] = sub_entity_urls

    # Import and expose view_helpers
    from mcp_server_datahub import view_helpers

    mcp_module.view_helpers = view_helpers  # type: ignore[attr-defined]
    sys.modules["datahub_integrations.mcp.view_helpers"] = view_helpers

    # Import and expose _token_estimator
    from mcp_server_datahub import _token_estimator

    mcp_module._token_estimator = _token_estimator  # type: ignore[attr-defined]
    sys.modules["datahub_integrations.mcp._token_estimator"] = _token_estimator

    # Create datahub_integrations.mcp.tools submodule
    tools_module = types.ModuleType("datahub_integrations.mcp.tools")
    sys.modules["datahub_integrations.mcp.tools"] = tools_module
    mcp_module.tools = tools_module  # type: ignore[attr-defined]

    # Import tool modules directly and get from sys.modules to avoid __init__.py shadowing
    # The __init__.py re-exports functions which shadows the module names

    # Get actual module objects from sys.modules (not the shadowed function refs)
    descriptions_module = sys.modules["mcp_server_datahub.tools.descriptions"]
    documents_module = sys.modules["mcp_server_datahub.tools.documents"]
    domains_module = sys.modules["mcp_server_datahub.tools.domains"]
    get_me_module = sys.modules["mcp_server_datahub.tools.get_me"]
    owners_module = sys.modules["mcp_server_datahub.tools.owners"]
    save_document_module = sys.modules["mcp_server_datahub.tools.save_document"]
    structured_properties_module = sys.modules[
        "mcp_server_datahub.tools.structured_properties"
    ]
    tags_module = sys.modules["mcp_server_datahub.tools.tags"]
    terms_module = sys.modules["mcp_server_datahub.tools.terms"]

    assertions_module = sys.modules["mcp_server_datahub.tools.assertions"]
    data_products_module = sys.modules["mcp_server_datahub.tools.data_products"]
    dataset_queries_module = sys.modules["mcp_server_datahub.tools.dataset_queries"]
    entities_module = sys.modules["mcp_server_datahub.tools.entities"]
    lineage_module = sys.modules["mcp_server_datahub.tools.lineage"]
    search_module = sys.modules["mcp_server_datahub.tools.search"]

    tools_module.assertions = assertions_module  # type: ignore[attr-defined]
    tools_module.data_products = data_products_module  # type: ignore[attr-defined]
    tools_module.dataset_queries = dataset_queries_module  # type: ignore[attr-defined]
    tools_module.descriptions = descriptions_module  # type: ignore[attr-defined]
    tools_module.documents = documents_module  # type: ignore[attr-defined]
    tools_module.domains = domains_module  # type: ignore[attr-defined]
    tools_module.entities = entities_module  # type: ignore[attr-defined]
    tools_module.get_me = get_me_module  # type: ignore[attr-defined]
    tools_module.lineage = lineage_module  # type: ignore[attr-defined]
    tools_module.owners = owners_module  # type: ignore[attr-defined]
    tools_module.save_document = save_document_module  # type: ignore[attr-defined]
    tools_module.search = search_module  # type: ignore[attr-defined]
    tools_module.structured_properties = structured_properties_module  # type: ignore[attr-defined]
    tools_module.tags = tags_module  # type: ignore[attr-defined]
    tools_module.terms = terms_module  # type: ignore[attr-defined]

    sys.modules["datahub_integrations.mcp.tools.assertions"] = assertions_module
    sys.modules["datahub_integrations.mcp.tools.data_products"] = data_products_module
    sys.modules["datahub_integrations.mcp.tools.dataset_queries"] = (
        dataset_queries_module
    )
    sys.modules["datahub_integrations.mcp.tools.descriptions"] = descriptions_module
    sys.modules["datahub_integrations.mcp.tools.documents"] = documents_module
    sys.modules["datahub_integrations.mcp.tools.domains"] = domains_module
    sys.modules["datahub_integrations.mcp.tools.entities"] = entities_module
    sys.modules["datahub_integrations.mcp.tools.get_me"] = get_me_module
    sys.modules["datahub_integrations.mcp.tools.lineage"] = lineage_module
    sys.modules["datahub_integrations.mcp.tools.owners"] = owners_module
    sys.modules["datahub_integrations.mcp.tools.save_document"] = save_document_module
    sys.modules["datahub_integrations.mcp.tools.search"] = search_module
    sys.modules["datahub_integrations.mcp.tools.structured_properties"] = (
        structured_properties_module
    )
    sys.modules["datahub_integrations.mcp.tools.tags"] = tags_module
    sys.modules["datahub_integrations.mcp.tools.terms"] = terms_module

# === End Compatibility Layer ===

os.environ["DATAHUB_TELEMETRY_ENABLED"] = "false"


@pytest.fixture(scope="module")
def anyio_backend() -> str:
    return "asyncio"
