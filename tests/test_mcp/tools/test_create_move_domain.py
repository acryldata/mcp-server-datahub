"""Tests for the create_domain and move_domain tools."""

from typing import Any, Callable, Dict, List, Optional, Sequence, Union
from unittest.mock import MagicMock, patch

import pytest
from datahub.metadata.schema_classes import DomainPropertiesClass, StatusClass

from datahub_integrations.mcp import graphql_helpers
from datahub_integrations.mcp.tools.domains import (
    _derived_domain_urn,
    create_domain,
    move_domain,
)

Handler = Union[dict, Exception, Callable[[dict], Any]]


class FakeGraph:
    """Answers execute_graphql by operation name and records every call.

    get_aspect reads of domainProperties go to the "domainProperties" handler,
    which gets the URN and returns a DomainPropertiesClass or None. Reads of
    status mark the URNs in ``deleted`` as soft-deleted.
    """

    def __init__(
        self, handlers: Dict[str, Handler], deleted: Sequence[str] = ()
    ) -> None:
        self.handlers = handlers
        self.deleted = set(deleted)
        self.calls: List[tuple] = []
        self.aspect_reads: List[str] = []

    def get_aspect(self, urn: str, aspect_type: type) -> Any:
        if aspect_type is StatusClass:
            return StatusClass(removed=urn in self.deleted)
        assert aspect_type is DomainPropertiesClass
        self.aspect_reads.append(urn)
        handler = self.handlers["domainProperties"]
        return handler(urn) if callable(handler) else handler

    def __call__(
        self,
        query: str,
        variables: Optional[dict] = None,
        operation_name: Optional[str] = None,
    ) -> Any:
        self.calls.append((operation_name, variables))
        handler = self.handlers[operation_name or ""]
        if callable(handler):
            handler = handler(variables or {})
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
    client._graph.get_aspect.side_effect = fake.get_aspect
    with patch(
        "datahub_integrations.mcp.graphql_helpers.get_datahub_client",
        return_value=client,
    ):
        return fn(**kwargs)


def _domain(
    urn: str, name: str, ancestors: Optional[List[str]] = None
) -> DomainPropertiesClass:
    """The domainProperties aspect of ``urn``; only the nearest ancestor is stored."""
    return DomainPropertiesClass(
        name=name, parentDomain=ancestors[0] if ancestors else None
    )


def _placements(
    domains: Dict[str, DomainPropertiesClass],
) -> Callable[[str], Optional[DomainPropertiesClass]]:
    """domainProperties handler: the given domains exist, every other URN is free."""
    return lambda urn: domains.get(urn)


# create_domain


def test_derived_domain_urn_is_stable_and_depends_on_parent():
    first = _derived_domain_urn("Marketing", None, 0)
    assert first == _derived_domain_urn("Marketing", None, 0)
    assert first.startswith("urn:li:domain:")
    assert first != _derived_domain_urn("Marketing", "urn:li:domain:parent", 0)
    assert first != _derived_domain_urn("Marketing", None, 1)
    assert first != _derived_domain_urn("marketing", None, 0)


def test_create_domain_creates_with_derived_id():
    urn = _derived_domain_urn("Marketing", None, 0)
    fake = FakeGraph(
        {
            "domainProperties": _placements({}),
            "findDomainsByName": {"listDomains": {"domains": []}},
            "createDomain": {"createDomain": urn},
        }
    )

    result = _run(fake, create_domain, name=" Marketing ", description="Campaign data")

    assert result == {"success": True, "domain_urn": urn, "created": True}
    assert fake.variables_of("createDomain") == {
        "input": {
            "id": urn[len("urn:li:domain:") :],
            "name": "Marketing",
            "description": "Campaign data",
        }
    }
    assert fake.variables_of("findDomainsByName")["parentDomain"] is None


def test_create_domain_under_parent_sends_parent():
    parent = "urn:li:domain:marketing"
    urn = _derived_domain_urn("Paid Media", parent, 0)
    fake = FakeGraph(
        {
            "domainProperties": _placements({parent: _domain(parent, "Marketing")}),
            "findDomainsByName": {"listDomains": {"domains": []}},
            "createDomain": {"createDomain": urn},
        }
    )

    result = _run(fake, create_domain, name="Paid Media", parent_domain_urn=parent)

    assert result["created"] is True
    assert result["domain_urn"] == urn
    domain_input = fake.variables_of("createDomain")["input"]
    assert domain_input["parentDomain"] == parent
    assert "description" not in domain_input
    assert fake.variables_of("findDomainsByName")["parentDomain"] == parent


def test_create_domain_retry_returns_existing_without_creating():
    urn = _derived_domain_urn("Marketing", None, 0)
    fake = FakeGraph(
        {"domainProperties": _placements({urn: _domain(urn, "Marketing")})}
    )

    result = _run(fake, create_domain, name="Marketing", description="ignored")

    assert result["success"] is True
    assert result["domain_urn"] == urn
    assert result["created"] is False
    assert "description was not applied" in result["note"]
    assert "createDomain" not in fake.ops()


def test_create_domain_returns_sibling_with_other_id():
    existing = "urn:li:domain:made-in-the-ui"
    fake = FakeGraph(
        {
            "domainProperties": _placements({}),
            "findDomainsByName": {
                "listDomains": {
                    "domains": [
                        {
                            "urn": "urn:li:domain:other",
                            "properties": {"name": "Marketing Ops"},
                        },
                        {"urn": existing, "properties": {"name": "Marketing"}},
                    ]
                }
            },
        }
    )

    result = _run(fake, create_domain, name="Marketing")

    assert result == {"success": True, "domain_urn": existing, "created": False}
    assert "createDomain" not in fake.ops()


def test_create_domain_ignores_fuzzy_name_matches():
    urn = _derived_domain_urn("Marketing", None, 0)
    fake = FakeGraph(
        {
            "domainProperties": _placements({}),
            "findDomainsByName": {
                "listDomains": {
                    "domains": [
                        {"urn": "urn:li:domain:x", "properties": {"name": "marketing"}},
                        {
                            "urn": "urn:li:domain:y",
                            "properties": {"name": "Marketing Ops"},
                        },
                    ]
                }
            },
            "createDomain": {"createDomain": urn},
        }
    )

    result = _run(fake, create_domain, name="Marketing")

    assert result["created"] is True
    assert result["domain_urn"] == urn


def test_create_domain_skips_derived_id_held_by_renamed_domain():
    slot0 = _derived_domain_urn("Marketing", None, 0)
    slot1 = _derived_domain_urn("Marketing", None, 1)
    fake = FakeGraph(
        {
            "domainProperties": _placements({slot0: _domain(slot0, "Renamed")}),
            "findDomainsByName": {"listDomains": {"domains": []}},
            "createDomain": {"createDomain": slot1},
        }
    )

    result = _run(fake, create_domain, name="Marketing")

    assert result["domain_urn"] == slot1
    assert fake.variables_of("createDomain")["input"]["id"] == slot1.split(":")[-1]


def test_create_domain_same_name_under_other_parent_is_not_reused():
    """A derived id whose domain has the name but sits under another parent is skipped."""
    slot0 = _derived_domain_urn("Marketing", None, 0)
    slot1 = _derived_domain_urn("Marketing", None, 1)
    fake = FakeGraph(
        {
            "domainProperties": _placements(
                {slot0: _domain(slot0, "Marketing", ["urn:li:domain:moved-under"])}
            ),
            "findDomainsByName": {"listDomains": {"domains": []}},
            "createDomain": {"createDomain": slot1},
        }
    )

    result = _run(fake, create_domain, name="Marketing")

    assert result["created"] is True
    assert result["domain_urn"] == slot1


def test_create_domain_name_conflict_returns_sibling():
    existing = "urn:li:domain:late-in-index"
    searches = iter(
        [
            {"listDomains": {"domains": []}},
            {
                "listDomains": {
                    "domains": [{"urn": existing, "properties": {"name": "Marketing"}}]
                }
            },
        ]
    )
    fake = FakeGraph(
        {
            "domainProperties": _placements({}),
            "findDomainsByName": lambda v: next(searches),
            "createDomain": Exception(
                '"Marketing" already exists in this domain. Please pick a unique name.'
            ),
        }
    )

    result = _run(fake, create_domain, name="Marketing", description="d")

    assert result["domain_urn"] == existing
    assert result["created"] is False
    assert "note" in result


def test_create_domain_id_taken_by_concurrent_call_returns_it():
    urn = _derived_domain_urn("Marketing", None, 0)
    reads = iter([None, _domain(urn, "Marketing")])
    fake = FakeGraph(
        {
            "domainProperties": lambda v: next(reads),
            "findDomainsByName": {"listDomains": {"domains": []}},
            "createDomain": Exception("This Domain already exists!"),
        }
    )

    result = _run(fake, create_domain, name="Marketing")

    assert result == {"success": True, "domain_urn": urn, "created": False}


def test_create_domain_other_errors_raise():
    fake = FakeGraph(
        {
            "domainProperties": _placements({}),
            "findDomainsByName": {"listDomains": {"domains": []}},
            "createDomain": Exception("Unauthorized to perform this action"),
        }
    )

    with pytest.raises(RuntimeError, match="Unauthorized"):
        _run(fake, create_domain, name="Marketing")


def test_create_domain_rejects_missing_parent():
    fake = FakeGraph({"domainProperties": _placements({})})

    with pytest.raises(ValueError, match="Parent domain does not exist"):
        _run(fake, create_domain, name="X", parent_domain_urn="urn:li:domain:nope")
    assert "createDomain" not in fake.ops()


@pytest.mark.parametrize(
    ("kwargs", "match"),
    [
        ({"name": "  "}, "name cannot be empty"),
        ({"name": "X", "parent_domain_urn": "urn:li:tag:x"}, "must be a domain URN"),
    ],
)
def test_create_domain_input_validation(kwargs, match):
    fake = FakeGraph({})
    with pytest.raises(ValueError, match=match):
        _run(fake, create_domain, **kwargs)
    assert fake.calls == []


# move_domain

CHILD = "urn:li:domain:child"
OLD_PARENT = "urn:li:domain:old-parent"
NEW_PARENT = "urn:li:domain:new-parent"


def test_move_domain_under_parent():
    fake = FakeGraph(
        {
            "domainProperties": _placements(
                {
                    CHILD: _domain(CHILD, "Child", [OLD_PARENT]),
                    NEW_PARENT: _domain(NEW_PARENT, "New"),
                }
            ),
            "moveDomain": {"moveDomain": True},
        }
    )

    result = _run(fake, move_domain, domain_urn=CHILD, parent_domain_urn=NEW_PARENT)

    assert result["success"] is True
    assert NEW_PARENT in result["message"]
    assert fake.variables_of("moveDomain") == {
        "input": {"resourceUrn": CHILD, "parentDomain": NEW_PARENT}
    }


def test_move_domain_to_top_level():
    fake = FakeGraph(
        {
            "domainProperties": _placements(
                {CHILD: _domain(CHILD, "Child", [OLD_PARENT])}
            ),
            "moveDomain": {"moveDomain": True},
        }
    )

    result = _run(fake, move_domain, domain_urn=CHILD, parent_domain_urn="")

    assert "top level" in result["message"]
    assert fake.variables_of("moveDomain")["input"]["parentDomain"] is None


@pytest.mark.parametrize(
    ("ancestors", "parent"),
    [([OLD_PARENT], OLD_PARENT), ([], None)],
)
def test_move_domain_already_there_is_noop(ancestors, parent):
    domains = {CHILD: _domain(CHILD, "Child", ancestors)}
    if parent:
        domains[parent] = _domain(parent, "Parent")
    fake = FakeGraph({"domainProperties": _placements(domains)})

    result = _run(fake, move_domain, domain_urn=CHILD, parent_domain_urn=parent)

    assert result["success"] is True
    assert "already" in result["message"]
    assert "moveDomain" not in fake.ops()


def test_move_domain_under_own_descendant_is_refused():
    grandchild = "urn:li:domain:grandchild"
    fake = FakeGraph(
        {
            "domainProperties": _placements(
                {
                    CHILD: _domain(CHILD, "Child", [OLD_PARENT]),
                    grandchild: _domain(grandchild, "Grandchild", [CHILD, OLD_PARENT]),
                }
            )
        }
    )

    with pytest.raises(ValueError, match="sub-domains"):
        _run(fake, move_domain, domain_urn=CHILD, parent_domain_urn=grandchild)
    assert "moveDomain" not in fake.ops()


def test_move_domain_under_itself_is_refused():
    fake = FakeGraph(
        {"domainProperties": _placements({CHILD: _domain(CHILD, "Child")})}
    )
    with pytest.raises(ValueError, match="under itself"):
        _run(fake, move_domain, domain_urn=CHILD, parent_domain_urn=CHILD)
    assert "moveDomain" not in fake.ops()


def test_move_domain_server_descendant_refusal_is_clear():
    fake = FakeGraph(
        {
            "domainProperties": _placements(
                {CHILD: _domain(CHILD, "Child"), NEW_PARENT: _domain(NEW_PARENT, "New")}
            ),
            "moveDomain": Exception(
                "Cannot move a domain under one of its own descendants."
            ),
        }
    )
    with pytest.raises(ValueError, match="own sub-domains"):
        _run(fake, move_domain, domain_urn=CHILD, parent_domain_urn=NEW_PARENT)


def test_move_domain_name_conflict_is_clear():
    fake = FakeGraph(
        {
            "domainProperties": _placements(
                {CHILD: _domain(CHILD, "Child"), NEW_PARENT: _domain(NEW_PARENT, "New")}
            ),
            "moveDomain": Exception(
                '"Child" already exists in the destination domain. Please pick a unique name.'
            ),
        }
    )
    with pytest.raises(ValueError, match="'Child' already exists"):
        _run(fake, move_domain, domain_urn=CHILD, parent_domain_urn=NEW_PARENT)


def test_move_domain_missing_domain():
    fake = FakeGraph({"domainProperties": _placements({})})
    with pytest.raises(ValueError, match="Domain does not exist"):
        _run(fake, move_domain, domain_urn=CHILD)


def test_move_domain_missing_parent():
    fake = FakeGraph(
        {"domainProperties": _placements({CHILD: _domain(CHILD, "Child")})}
    )
    with pytest.raises(ValueError, match="Parent domain does not exist"):
        _run(fake, move_domain, domain_urn=CHILD, parent_domain_urn=NEW_PARENT)


def test_move_domain_returns_false():
    fake = FakeGraph(
        {
            "domainProperties": _placements(
                {CHILD: _domain(CHILD, "Child", [OLD_PARENT])}
            ),
            "moveDomain": {"moveDomain": False},
        }
    )
    with pytest.raises(RuntimeError, match="returned false"):
        _run(fake, move_domain, domain_urn=CHILD)


def test_move_domain_reads_parent_from_aspect_not_graphql():
    """GraphQL parentDomains hides parents the caller cannot view; the aspect does not.

    The domain's direct parent is only in its domainProperties aspect, so the
    move is not mistaken for a no-op and no GraphQL lookup is made.
    """
    hidden_parent = "urn:li:domain:hidden"
    fake = FakeGraph(
        {
            "domainProperties": _placements(
                {CHILD: _domain(CHILD, "Child", [hidden_parent])}
            ),
            "moveDomain": {"moveDomain": True},
        }
    )

    result = _run(fake, move_domain, domain_urn=CHILD)

    assert "top level" in result["message"]
    assert fake.ops() == ["moveDomain"]


def test_move_domain_descendant_check_walks_aspects():
    """The target's ancestors are read level by level from each aspect."""
    mid = "urn:li:domain:mid"
    leaf = "urn:li:domain:leaf"
    fake = FakeGraph(
        {
            "domainProperties": _placements(
                {
                    CHILD: _domain(CHILD, "Child", [OLD_PARENT]),
                    mid: _domain(mid, "Mid", [CHILD]),
                    leaf: _domain(leaf, "Leaf", [mid]),
                    OLD_PARENT: _domain(OLD_PARENT, "Old"),
                }
            )
        }
    )

    with pytest.raises(ValueError, match="sub-domains"):
        _run(fake, move_domain, domain_urn=CHILD, parent_domain_urn=leaf)
    assert "moveDomain" not in fake.ops()
    assert fake.aspect_reads[:3] == [CHILD, leaf, mid]


def test_move_domain_descendant_walk_stops_on_cycle():
    a = "urn:li:domain:a"
    b = "urn:li:domain:b"
    fake = FakeGraph(
        {
            "domainProperties": _placements(
                {
                    CHILD: _domain(CHILD, "Child"),
                    a: _domain(a, "A", [b]),
                    b: _domain(b, "B", [a]),
                }
            ),
            "moveDomain": {"moveDomain": True},
        }
    )

    result = _run(fake, move_domain, domain_urn=CHILD, parent_domain_urn=a)

    assert result["success"] is True
    assert fake.variables_of("moveDomain")["input"]["parentDomain"] == a


# Soft-deleted domains keep their aspects; only status says they are gone.


def test_create_domain_skips_soft_deleted_domain_at_derived_id():
    """Creating into a deleted domain's id would leave it hidden: use the next slot."""
    slot0 = _derived_domain_urn("Marketing", None, 0)
    slot1 = _derived_domain_urn("Marketing", None, 1)
    fake = FakeGraph(
        {
            "domainProperties": _placements({slot0: _domain(slot0, "Marketing")}),
            "findDomainsByName": {"listDomains": {"domains": []}},
            "createDomain": {"createDomain": slot1},
        },
        deleted=[slot0],
    )

    result = _run(fake, create_domain, name="Marketing")

    assert result == {"success": True, "domain_urn": slot1, "created": True}
    assert fake.variables_of("createDomain")["input"]["id"] == slot1.split(":")[-1]


def test_create_domain_ignores_soft_deleted_sibling():
    urn = _derived_domain_urn("Marketing", None, 0)
    deleted_sibling = "urn:li:domain:deleted-in-the-ui"
    fake = FakeGraph(
        {
            "domainProperties": _placements({}),
            "findDomainsByName": {
                "listDomains": {
                    "domains": [
                        {"urn": deleted_sibling, "properties": {"name": "Marketing"}}
                    ]
                }
            },
            "createDomain": {"createDomain": urn},
        },
        deleted=[deleted_sibling],
    )

    result = _run(fake, create_domain, name="Marketing")

    assert result["created"] is True
    assert result["domain_urn"] == urn


def test_create_domain_rejects_soft_deleted_parent():
    parent = "urn:li:domain:gone"
    fake = FakeGraph(
        {"domainProperties": _placements({parent: _domain(parent, "Gone")})},
        deleted=[parent],
    )

    with pytest.raises(ValueError, match="has been deleted"):
        _run(fake, create_domain, name="X", parent_domain_urn=parent)
    assert "createDomain" not in fake.ops()


def test_move_domain_rejects_soft_deleted_domain():
    fake = FakeGraph(
        {
            "domainProperties": _placements(
                {CHILD: _domain(CHILD, "Child", [OLD_PARENT])}
            )
        },
        deleted=[CHILD],
    )

    with pytest.raises(ValueError, match="has been deleted"):
        _run(fake, move_domain, domain_urn=CHILD)
    assert "moveDomain" not in fake.ops()


def test_move_domain_rejects_soft_deleted_parent():
    fake = FakeGraph(
        {
            "domainProperties": _placements(
                {CHILD: _domain(CHILD, "Child"), NEW_PARENT: _domain(NEW_PARENT, "New")}
            )
        },
        deleted=[NEW_PARENT],
    )

    with pytest.raises(ValueError, match="has been deleted"):
        _run(fake, move_domain, domain_urn=CHILD, parent_domain_urn=NEW_PARENT)
    assert "moveDomain" not in fake.ops()


def test_move_domain_ancestor_walk_stops_at_soft_deleted_ancestor():
    """CHILD sits under a deleted domain, so the target is not its sub-domain."""
    deleted_mid = "urn:li:domain:deleted-mid"
    target = "urn:li:domain:target"
    fake = FakeGraph(
        {
            "domainProperties": _placements(
                {
                    CHILD: _domain(CHILD, "Child"),
                    target: _domain(target, "Target", [deleted_mid]),
                    deleted_mid: _domain(deleted_mid, "Mid", [CHILD]),
                }
            ),
            "moveDomain": {"moveDomain": True},
        },
        deleted=[deleted_mid],
    )

    result = _run(fake, move_domain, domain_urn=CHILD, parent_domain_urn=target)

    assert result["success"] is True
    assert fake.variables_of("moveDomain")["input"]["parentDomain"] == target
