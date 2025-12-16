from typing import Callable, Protocol

import pytest

from prospect_core.core.graph import Edge, Graph, Node


class HasAsDict(Protocol):
    def as_dict(self) -> dict[str, Callable]: ...  # type: ignore[type-arg]


@pytest.fixture
def graph(
    nodes: list[Node],  # type: ignore[type-arg]
    edges: list[Edge],
) -> Graph:  # type: ignore[type-arg]

    return Graph(
        nodes=nodes,
        edges=edges,
    )
