"""Entity retrieval tools for DataHub MCP server."""

import json
from typing import Callable, Dict, Iterator, List, Optional

from datahub.errors import ItemNotFoundError
from json_repair import repair_json
from loguru import logger

from ..arg_validation import OptionalStrList, StrListOrStr
from .. import graphql_helpers
from ..version_requirements import read_only

entity_details_fragment_gql = (
    graphql_helpers.GQL_DIR / "entity_details.gql"
).read_text()
query_entity_gql = (graphql_helpers.GQL_DIR / "query_entity.gql").read_text()
assertion_entity_gql = (graphql_helpers.GQL_DIR / "assertion_entity.gql").read_text()
related_documents_gql = (graphql_helpers.GQL_DIR / "related_documents.gql").read_text()
document_okf_gql = (graphql_helpers.GQL_DIR / "document_okf.gql").read_text()


@read_only
def get_entities(urns: StrListOrStr) -> List[dict] | dict:
    """Get detailed information about one or more entities by their DataHub URNs.

    IMPORTANT: Pass an array of URNs to retrieve multiple entities in a single call - this is much
    more efficient than calling this tool multiple times. When examining search results, always pass
    an array with the top 3-10 result URNs to compare and find the best match.

    Supports all entity types including datasets, assertions, incidents, dashboards, charts,
    users, groups, and more. The response fields vary based on the entity type.

    For an assertion, `info` holds its definition and `runEvents` its last 10 completed
    runs with observed values (actualAggValue, rowCount, nativeResults, error, severity)
    and failed/errored counts.

    A document with OKF (Open Knowledge Format) frontmatter returns `okfProperties`:
    type, status, conceptId, declaredId, description, staleAfter (epoch ms), bundle
    and the parsed frontmatter (left out, with `frontmatterOmitted`, when large).

    A data contract URN returns its `status` and its member assertions, each with its
    latest completed run. Judge a contract the way the DataHub contract tab does, in
    this order: `status.state` PENDING means pending (normal for contracts created
    from YAML); otherwise classify each member's latest completed run: SUCCESS as
    PASSING, FAILURE as FAILING, ERROR as ERROR, INIT or no run as not run, which
    does not count. No member with a run means no assertions have run; every member
    that has run is PASSING means passing; any FAILING means failing; any ERROR means
    erroring. Data quality members are capped: past the cap, failing and erroring
    members come first, then passing, then not run, and `properties.dataQualityTotal`
    gives the full count, so the verdict still holds.
    """
    client = graphql_helpers.get_datahub_client()

    # Handle JSON-stringified arrays (same issue as filters in search tool)
    # Some MCP clients/LLMs pass arrays as JSON strings instead of proper lists
    if isinstance(urns, str):
        urns_str = urns.strip()  # Remove leading/trailing whitespace

        # Try to parse as JSON array first
        if urns_str.startswith("["):
            try:
                # Use json_repair to handle malformed JSON from LLMs
                urns = json.loads(repair_json(urns_str))
                return_single = False
            except (json.JSONDecodeError, Exception) as e:
                logger.warning(
                    f"Failed to parse URNs as JSON array: {e}. Treating as single URN."
                )
                # Not valid JSON, treat as single URN string
                urns = [urns_str]
                return_single = True
        else:
            # Single URN string
            urns = [urns_str]
            return_single = True
    else:
        return_single = False

    # Trim whitespace from each URN (defensive against string concatenation issues)
    urns = [urn.strip() for urn in urns]

    results = []
    for urn in urns:
        try:
            # Check if entity exists first
            if not client._graph.exists(urn):
                logger.warning(f"Entity not found during existence check: {urn}")
                if return_single:
                    raise ItemNotFoundError(f"Entity {urn} not found")
                results.append({"error": f"Entity {urn} not found", "urn": urn})
                continue

            # Special handling for Query entities (not part of Entity union type)
            is_query = urn.startswith("urn:li:query:")

            # Execute the appropriate GraphQL query
            variables = {"urn": urn}
            if is_query:
                result = graphql_helpers.execute_graphql(
                    client._graph,
                    query=query_entity_gql,
                    variables=variables,
                    operation_name="GetQueryEntity",
                )["entity"]
            elif urn.startswith("urn:li:assertion:"):
                # Own document, so a server too old for its newer fields falls back
                # on this query alone and GetEntity keeps its other tagged fields.
                result = graphql_helpers.execute_graphql(
                    client._graph,
                    query=assertion_entity_gql,
                    variables=variables,
                    operation_name="GetAssertionEntity",
                )["entity"]
            else:
                result = graphql_helpers.execute_graphql(
                    client._graph,
                    query=entity_details_fragment_gql,
                    variables=variables,
                    operation_name="GetEntity",
                )["entity"]

            # Check if entity data was returned
            if result is None:
                raise ItemNotFoundError(
                    f"Entity {urn} exists but no data could be retrieved. "
                    f"This can happen if the entity has no aspects ingested yet, or if there's a permissions issue."
                )

            if urn.startswith("urn:li:document:"):
                try:
                    okf_result = graphql_helpers.execute_graphql(
                        client._graph,
                        query=document_okf_gql,
                        variables=variables,
                        operation_name="GetDocumentOkfProperties",
                    )["entity"]
                    if okf_result and okf_result.get("okfProperties"):
                        result["okfProperties"] = okf_result["okfProperties"]
                except Exception as e:
                    logger.debug(f"Could not fetch OKF properties for {urn}: {e}")

            # Fetch related documents for supported entity types
            try:
                related_docs_input = {"start": 0, "count": 10}
                related_docs_result = graphql_helpers.execute_graphql(
                    client._graph,
                    query=related_documents_gql,
                    variables={"urn": urn, "input": related_docs_input},
                    operation_name="getRelatedDocuments",
                )
                if (
                    related_docs_result
                    and related_docs_result.get("entity")
                    and related_docs_result["entity"].get("relatedDocuments")
                ):
                    result["relatedDocuments"] = (
                        graphql_helpers.clean_related_documents_response(
                            related_docs_result["entity"]["relatedDocuments"]
                        )
                    )
            except Exception as e:
                logger.debug(
                    f"Could not fetch related documents for {urn}: {e}. This entity type may not support related documents."
                )

            graphql_helpers.inject_urls_for_urns(client._graph, result, [""])
            graphql_helpers.truncate_descriptions(result)

            results.append(graphql_helpers.clean_get_entities_response(result))

        except Exception as e:
            logger.warning(f"Error fetching entity {urn}: {e}")
            if return_single:
                raise
            results.append({"error": str(e), "urn": urn})

    # Return single dict if single URN was passed, array otherwise
    return results[0] if return_single else results


@read_only
def list_schema_fields(
    urn: str,
    keywords: OptionalStrList = None,
    limit: int = 100,
    offset: int = 0,
) -> dict:
    """List schema fields for a dataset, with optional keyword filtering and pagination.

    Useful when schema fields were truncated in search results (schemaFieldsTruncated present)
    and you need to explore specific columns. Supports pagination for large schemas.
    Unlike get_entities, each returned field also carries its structured properties
    (e.g. ai_context.*) when they are set.

    Args:
        urn: Dataset URN
        keywords: Optional list of keywords to filter schema fields (OR matching).
                 - Single keyword: Treated as one keyword (NOT split on whitespace). Use for field names or exact phrases.
                 - Multiple keywords: Multiple keywords, matches any (OR logic).
                 - None or empty list: Returns all fields in priority order (same as get_entities).
                 Matches against fieldPath, description, label, tags, glossary terms, and
                 structured property values.
                 Matching fields are returned first, sorted by match count.
        limit: Maximum number of fields to return (default: 100)
        offset: Number of fields to skip for pagination (default: 0)

    Returns:
        Dictionary with:
        - urn: The dataset URN
        - fields: List of schema fields (paginated)
        - totalFields: Total number of fields in the schema
        - returned: Number of fields actually returned
        - remainingCount: Number of fields not included after offset (accounts for limit and token budget)
        - matchingCount: Number of fields that matched keywords (if keywords provided, None otherwise)
        - offset: The offset used

    Examples:
        # Single keyword (list) - search for exact field name or phrase
        list_schema_fields(urn="urn:li:dataset:(...)", keywords=["user_email"])
        # Returns fields matching "user_email" (like user_email_address, primary_user_email)

        # Multiple keywords (list) - OR matching
        list_schema_fields(urn="urn:li:dataset:(...)", keywords=["email", "user"])
        # Returns fields containing "email" OR "user" (user_email, contact_email, user_id, etc.)

        # Pagination through all fields
        list_schema_fields(urn="urn:li:dataset:(...)", limit=100, offset=0)   # First 100
        list_schema_fields(urn="urn:li:dataset:(...)", limit=100, offset=100) # Next 100

        # Robust continuation (returned can be smaller than limit when the token budget is reached)
        page = list_schema_fields(urn="urn:li:dataset:(...)", limit=100, offset=0)
        next_offset = page["offset"] + page["returned"]
        if page["remainingCount"] > 0:
            list_schema_fields(urn="urn:li:dataset:(...)", limit=100, offset=next_offset)

        # Combine filtering + pagination
        list_schema_fields(urn="urn:li:dataset:(...)", keywords=["user"], limit=50, offset=0)
    """
    client = graphql_helpers.get_datahub_client()

    # Normalize keywords to list (None means no filtering)
    keywords_lower = None
    if keywords is not None:
        if isinstance(keywords, str):
            keywords = [keywords]
        keywords_lower = [kw.lower() for kw in keywords]

    # Fetch entity
    if not client._graph.exists(urn):
        raise ItemNotFoundError(f"Entity {urn} not found")

    # Execute GraphQL query to get full schema
    variables = {"urn": urn}
    result = graphql_helpers.execute_graphql(
        client._graph,
        query=entity_details_fragment_gql,
        variables=variables,
        operation_name="GetEntity",
    )["entity"]

    # Check if entity data was returned
    if result is None:
        raise ItemNotFoundError(
            f"Entity {urn} exists but no data could be retrieved. "
            f"This can happen if the entity has no aspects ingested yet, or if there's a permissions issue."
        )

    # Apply same preprocessing as get_entities
    graphql_helpers.inject_urls_for_urns(client._graph, result, [""])
    graphql_helpers.truncate_descriptions(result)

    # Extract total field count before processing
    total_fields = len((result.get("schemaMetadata") or {}).get("fields", []))

    if total_fields == 0:
        return {
            "urn": urn,
            "fields": [],
            "totalFields": 0,
            "returned": 0,
            "remainingCount": 0,
            "matchingCount": None,
            "offset": offset,
        }

    # Define custom sorting function for keyword matching
    sort_fn: Optional[Callable[[List[dict]], Iterator[dict]]] = None
    matching_count = None

    if keywords_lower:
        # Cache keyword scores so each field's structured-property extraction runs
        # once. Keyed by fieldPath (not id()) because matching_count scores the raw
        # response fields while the sort scores the rebuilt copies from
        # clean_gql_response, so the two passes see different dict objects.
        score_cache: Dict[object, int] = {}

        # Helper function to score a field by keyword matches
        def score_field_by_keywords(field: dict) -> int:
            """
            Score a field by counting keyword match coverage across its metadata.

            Scoring logic (OR matching):
            - Each keyword gets +1 if it appears in ANY searchable text (substring match)
            - Multiple occurrences of the same keyword in one text still count as +1
            - Higher score = more aspects of the field match the keywords

            Searchable texts (in order of priority):
            1. fieldPath (column name)
            2. description
            3. label
            4. tag names
            5. glossary term names
            6. structured property values (e.g. ai_context.instructions)

            Example:
                keywords = ["email", "user"]
                field = {
                    "fieldPath": "user_email",        # matches both
                    "description": "User's email",    # matches both
                    "tags": ["PII"]                   # matches neither
                }
                Score = 4 (email in fieldPath + email in desc + user in fieldPath + user in desc)

            Returns:
                Integer score (0 = no matches, higher = more coverage)
            """
            cache_key = field.get("fieldPath") or id(field)
            if (cached := score_cache.get(cache_key)) is not None:
                return cached

            searchable_texts = [
                field.get("fieldPath", ""),
                field.get("description", ""),
                field.get("label", ""),
            ]

            # Add tag names
            if tags := field.get("tags"):
                if tag_list := tags.get("tags"):
                    searchable_texts.extend(
                        [
                            (t.get("tag", {}).get("properties") or {}).get("name", "")
                            for t in tag_list
                        ]
                    )

            # Add glossary term names
            if glossary_terms := field.get("glossaryTerms"):
                if terms_list := glossary_terms.get("terms"):
                    searchable_texts.extend(
                        [
                            (t.get("term", {}).get("properties") or {}).get("name", "")
                            for t in terms_list
                        ]
                    )

            # Add structured property values (e.g. ai_context.instructions). Score on
            # the raw (untruncated) values so a keyword past the char limit still matches.
            if schema_field_entity := field.get("schemaFieldEntity"):
                searchable_texts.extend(
                    str(value)
                    for value in graphql_helpers.extract_structured_properties(
                        schema_field_entity, truncate=False
                    ).values()
                )

            # Count keyword coverage: +1 for each (keyword, text) pair that matches
            # Note: Substring matching, case-insensitive
            score = sum(
                1
                for kw in keywords_lower
                for text in searchable_texts
                if text and kw in text.lower()
            )
            score_cache[cache_key] = score
            return score

        # Pre-compute matching count (need all fields for this)
        fields_for_counting = (result.get("schemaMetadata") or {}).get("fields", [])
        matching_count = sum(
            1 for field in fields_for_counting if score_field_by_keywords(field) > 0
        )

        # Define sort function for clean_get_entities_response
        def sort_by_keyword_match(fields: List[dict]) -> Iterator[dict]:
            """Sort fields by keyword match count (descending), then alphabetically."""
            scored_fields = [
                (score_field_by_keywords(field), field) for field in fields
            ]
            scored_fields.sort(key=lambda x: (-x[0], x[1].get("fieldPath", "")))
            return iter(field for _, field in scored_fields)

        sort_fn = sort_by_keyword_match

    # Use clean_get_entities_response for consistent processing
    cleaned_entity = graphql_helpers.clean_get_entities_response(
        result,
        sort_fn=sort_fn,
        offset=offset,
        limit=limit,
        include_structured_properties=True,
    )

    # Extract the cleaned fields and metadata
    schema_metadata = cleaned_entity.get("schemaMetadata", {})
    cleaned_fields = schema_metadata.get("fields", [])

    # Calculate how many fields remain after what we returned
    # This accounts for both pagination and token budget constraints
    # An offset beyond the end is a valid empty page. Keep the public count
    # non-negative so callers can reliably stop at remainingCount == 0.
    remaining_count = max(0, total_fields - offset - len(cleaned_fields))

    return {
        "urn": urn,
        "fields": cleaned_fields,
        "totalFields": total_fields,
        "returned": len(cleaned_fields),
        "remainingCount": remaining_count,
        "matchingCount": matching_count,
        "offset": offset,
    }
