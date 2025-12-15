from copy import deepcopy

import pytest

from prospect_core.core.graph import Edge, FunctionCallDefn, Graph, Node

from ...utils import escape_braces
from .components import (
    BaseVariables,
    GlobalVariables,
    Metadata,
    PathObj,
    PulledVariables,
    SpyAggMethods,
    SpyNode,
    SpyPullMethods,
)


def test_Edge_raises_ValueError_if_dup_node_ids() -> None:
    with pytest.raises(
        ValueError,
        match=escape_braces(
            r"1 validation error for Edge\n  Value error, edge: (5, 'foo') has a cyclical dependency."
        ),
    ):
        _ = Edge(
            id=5,
            name="foo",
            downstream_node_id=0,
            upstream_node_id=0,
            pull_from_downstream_functions=[],
            pull_from_upstream_functions=[],
        )


@pytest.mark.parametrize(
    "nodes, edges, global_variables",
    [
        pytest.param(
            ["node00", "node01"],
            ["edge_node00->node01"],
            GlobalVariables(global_var0=25),
            id="basic_graph",
        )
    ],
    indirect=["nodes", "edges", "global_variables"],
)
def test_can_make_graph(
    graph: Graph[BaseVariables, PulledVariables, Metadata, GlobalVariables],
) -> None:
    """Test basic graph creation."""
    assert isinstance(graph, Graph)


@pytest.mark.parametrize(
    "nodes, edges",
    [
        pytest.param(
            ["node00", "node01"],
            ["edge_node00->node01"],
            id="basic_graph",
        )
    ],
    indirect=["nodes", "edges"],
)
@pytest.mark.parametrize(
    "name_or_id, expected_match",
    [
        pytest.param(
            "id",
            r"1 validation error for Graph\nnodes\n  Value error, Duplicated ids: {0: [(0, 'node00'), (0, 'node1000')]}",
            id="id",
        ),
        pytest.param(
            "name",
            r"1 validation error for Graph\nnodes\n  Value error, Duplicated names: {'node00': [(0, 'node00'), (1000, 'node00')]} ",
            id="name",
        ),
        pytest.param(
            "both",
            r"1 validation error for Graph\nnodes\n  Value error, Duplicated ids: {0: [(0, 'node00'), (0, 'node00')]}.\nDuplicated names: {'node00': [(0, 'node00'), (0, 'node00')]}",
            id="both",
        ),
    ],
)
def test_Graph_raises_ValueError_if_nodes_id_name_not_unique(
    nodes: list[Node[BaseVariables, PulledVariables, Metadata]],
    edges: list[Edge],
    global_variables: GlobalVariables,
    spy_agg_methods: SpyAggMethods,
    spy_pull_methods: SpyPullMethods,
    name_or_id: str,
    expected_match: str,
) -> None:
    """Test unique node id and name checking behaviour for nodes."""

    # add a node with a duplicated id, name or both
    if name_or_id == "name":
        duped_node = nodes[0].model_copy(update={"id": 1000})
    elif name_or_id == "id":
        duped_node = nodes[0].model_copy(update={"name": "node1000"})
    else:
        duped_node = nodes[0].model_copy()
    nodes.append(duped_node)

    with pytest.raises(ValueError, match=escape_braces(expected_match)):
        _ = Graph(
            nodes=nodes,
            edges=edges,
            global_variables=global_variables,
            pull_methods=spy_pull_methods.as_dict(),
            agg_methods=spy_agg_methods.as_dict(),
        )


@pytest.mark.parametrize(
    "nodes, edges",
    [
        pytest.param(
            ["node00", "node01"],
            ["edge_node00->node01"],
            id="basic_graph",
        )
    ],
    indirect=["nodes", "edges"],
)
@pytest.mark.parametrize(
    "name_or_id, expected_match",
    [
        pytest.param(
            "id",
            r"1 validation error for Graph\nedges\n  Value error, Duplicated ids: {10: [(10, 'edge_node00->node01'), (10, 'edge_node00->node02')]}",
            id="id",
        ),
        pytest.param(
            "name",
            r"1 validation error for Graph\nedges\n  Value error, Duplicated names: {'edge_node00->node01': [(10, 'edge_node00->node01'), (1000, 'edge_node00->node01')]}",
            id="name",
        ),
        pytest.param(
            "both",
            r"1 validation error for Graph\nedges\n  Value error, Duplicated ids: {10: [(10, 'edge_node00->node01'), (10, 'edge_node00->node01')]}.\nDuplicated names: {'edge_node00->node01': [(10, 'edge_node00->node01'), (10, 'edge_node00->node01')]}.",
            id="both",
        ),
    ],
)
def test_Graph_raises_ValueError_if_edge_id_name_not_unique(
    nodes: list[Node[BaseVariables, PulledVariables, Metadata]],
    edges: list[Edge],
    global_variables: GlobalVariables,
    spy_agg_methods: SpyAggMethods,
    spy_pull_methods: SpyPullMethods,
    name_or_id: str,
    expected_match: str,
) -> None:
    """Test unique node id and name checking behaviour for edges."""

    # add a edge with a duplicated id, name or both
    if name_or_id == "name":
        duped_edge = edges[0].model_copy(update={"id": 1000})
    elif name_or_id == "id":
        duped_edge = edges[0].model_copy(update={"name": "edge_node00->node02"})
    else:
        duped_edge = edges[0].model_copy()
    edges.append(duped_edge)

    with pytest.raises(ValueError, match=escape_braces(expected_match)):
        _ = Graph(
            nodes=nodes,
            edges=edges,
            global_variables=global_variables,
            pull_methods=spy_pull_methods.as_dict(),
            agg_methods=spy_agg_methods.as_dict(),
        )


@pytest.mark.parametrize(
    "nodes, edges",
    [
        pytest.param(
            ["node00", "node01"],
            ["edge_node00->node01"],
            id="basic_graph",
        )
    ],
    indirect=["nodes", "edges"],
)
@pytest.mark.parametrize(
    "direction, expected_match",
    [
        pytest.param(
            "same_direction",
            r"1 validation error for Graph\nedges\n  Value error, Duplicate edges in same direction: [(20, 'edge_node00->node01_dup')].",
            id="same_direction",
        ),
        pytest.param(
            "opposite_direction",
            r"1 validation error for Graph\nedges\n  Value error, Bidirectional edges found (violates acyclic property): [(20, 'edge_node01->node00')].",
            id="opposite_direction",
        ),
        pytest.param(
            "both",
            r"1 validation error for Graph\nedges\n  Value error, Duplicate edges in same direction: [(20, 'edge_node00->node01_dup')].\nBidirectional edges found (violates acyclic property): [(30, 'edge_node01->node00')].",
            id="both",
        ),
    ],
)
def test_Graph_raises_ValueError_if_edge_duplicated(
    nodes: list[Node[BaseVariables, PulledVariables, Metadata]],
    edges: list[Edge],
    global_variables: GlobalVariables,
    spy_agg_methods: SpyAggMethods,
    spy_pull_methods: SpyPullMethods,
    direction: str,
    expected_match: str,
) -> None:
    """Test unique edge checking behaviour."""

    # Add duplicate edge(s) based on direction parameter
    if direction == "same_direction":
        # Add another edge in the same direction (node00->node01)
        duped_edge = Edge(
            id=20,
            name="edge_node00->node01_dup",
            upstream_node_id=0,
            downstream_node_id=1,
            pull_from_downstream_functions=[],
            pull_from_upstream_functions=[],
        )
        edges.append(duped_edge)
    elif direction == "opposite_direction":
        # Add an edge in the opposite direction (node01->node00)
        opposite_edge = Edge(
            id=20,
            name="edge_node01->node00",
            upstream_node_id=1,
            downstream_node_id=0,
            pull_from_downstream_functions=[],
            pull_from_upstream_functions=[],
        )
        edges.append(opposite_edge)
    elif direction == "both":
        # Add both: a same direction duplicate and an opposite direction edge
        duped_edge = Edge(
            id=20,
            name="edge_node00->node01_dup",
            upstream_node_id=0,
            downstream_node_id=1,
            pull_from_downstream_functions=[],
            pull_from_upstream_functions=[],
        )
        opposite_edge = Edge(
            id=30,
            name="edge_node01->node00",
            upstream_node_id=1,
            downstream_node_id=0,
            pull_from_downstream_functions=[],
            pull_from_upstream_functions=[],
        )
        edges.append(duped_edge)
        edges.append(opposite_edge)

    with pytest.raises(ValueError, match=escape_braces(expected_match)):
        _ = Graph(
            nodes=nodes,
            edges=edges,
            global_variables=global_variables,
            pull_methods=spy_pull_methods.as_dict(),
            agg_methods=spy_agg_methods.as_dict(),
        )


@pytest.mark.parametrize(
    "nodes, edges",
    [
        pytest.param(
            ["node00", "node01"],
            ["edge_node00->node01"],
            id="basic_graph",
        )
    ],
    indirect=["nodes", "edges"],
)
@pytest.mark.parametrize(
    "direction, expected_match",
    [
        pytest.param(
            "upstream",
            r"1 validation error for Graph\n  Value error, The following edges have missing upstream keys: [(10, 'edge_node00->node01', 'missing_upstream_method')].\nThe following edges have missing downstream keys: [].",
            id="upstream",
        ),
        pytest.param(
            "downstream",
            r"1 validation error for Graph\n  Value error, The following edges have missing upstream keys: [].\nThe following edges have missing downstream keys: [(10, 'edge_node00->node01', 'missing_downstream_method')].",
            id="downstream",
        ),
        pytest.param(
            "both",
            r"1 validation error for Graph\n  Value error, The following edges have missing upstream keys: [(10, 'edge_node00->node01', 'missing_upstream_method')].\nThe following edges have missing downstream keys: [(10, 'edge_node00->node01', 'missing_downstream_method')].",
            id="both",
        ),
    ],
)
def test_Graph_raises_ValueError_if_missing_pull_method_key(
    nodes: list[Node[BaseVariables, PulledVariables, Metadata]],
    edges: list[Edge],
    global_variables: GlobalVariables,
    spy_agg_methods: SpyAggMethods,
    spy_pull_methods: SpyPullMethods,
    direction: str,
    expected_match: str,
) -> None:
    """Test that Graph validates pull method keys exist in pull_methods dict."""

    # Modify edge to reference missing pull method key(s)
    if direction == "upstream":
        duped_edge = edges[0].model_copy(
            update={
                "pull_from_upstream_functions": [
                    FunctionCallDefn(key="missing_upstream_method", config=None)
                ]
            }
        )
    elif direction == "downstream":
        duped_edge = edges[0].model_copy(
            update={
                "pull_from_downstream_functions": [
                    FunctionCallDefn(key="missing_downstream_method", config=None)
                ]
            }
        )
    else:
        duped_edge = edges[0].model_copy(
            update={
                "pull_from_upstream_functions": [
                    FunctionCallDefn(key="missing_upstream_method", config=None)
                ],
                "pull_from_downstream_functions": [
                    FunctionCallDefn(key="missing_downstream_method", config=None)
                ],
            }
        )
    edges[0] = duped_edge

    with pytest.raises(ValueError, match=escape_braces(expected_match)):
        _ = Graph(
            nodes=nodes,
            edges=edges,
            global_variables=global_variables,
            pull_methods=spy_pull_methods.as_dict(),
            agg_methods=spy_agg_methods.as_dict(),
        )


@pytest.mark.parametrize(
    "nodes, edges",
    [
        pytest.param(
            ["node00", "node01"],
            ["edge_node00->node01"],
            id="basic_graph",
        )
    ],
    indirect=["nodes", "edges"],
)
@pytest.mark.parametrize(
    "direction, expected_match",
    [
        pytest.param(
            "downstream",
            r"1 validation error for Graph\n  Value error, The following nodes have missing downstream aggregation keys: [(0, 'node00', 'missing_downstream_agg')].\nThe following nodes have missing upstream aggregation keys: [].",
            id="downstream",
        ),
        pytest.param(
            "upstream",
            r"1 validation error for Graph\n  Value error, The following nodes have missing downstream aggregation keys: [].\nThe following nodes have missing upstream aggregation keys: [(0, 'node00', 'missing_upstream_agg')].",
            id="upstream",
        ),
        pytest.param(
            "both",
            r"1 validation error for Graph\n  Value error, The following nodes have missing downstream aggregation keys: [(0, 'node00', 'missing_downstream_agg')].\nThe following nodes have missing upstream aggregation keys: [(0, 'node00', 'missing_upstream_agg')].",
            id="both",
        ),
    ],
)
def test_Graph_raises_ValueError_if_missing_agg_method_key(
    nodes: list[Node[BaseVariables, PulledVariables, Metadata]],
    edges: list[Edge],
    global_variables: GlobalVariables,
    spy_agg_methods: SpyAggMethods,
    spy_pull_methods: SpyPullMethods,
    direction: str,
    expected_match: str,
) -> None:
    """Test that Graph validates aggregation method keys exist in agg_methods dict."""

    # Modify node to reference missing aggregation method key(s)
    if direction == "downstream":
        duped_node = nodes[0].model_copy(
            update={
                "pull_from_downstream_agg_functions": [
                    FunctionCallDefn(key="missing_downstream_agg", config=None)
                ]
            }
        )
    elif direction == "upstream":
        duped_node = nodes[0].model_copy(
            update={
                "pull_from_upstream_agg_functions": [
                    FunctionCallDefn(key="missing_upstream_agg", config=None)
                ]
            }
        )
    else:
        duped_node = nodes[0].model_copy(
            update={
                "pull_from_downstream_agg_functions": [
                    FunctionCallDefn(key="missing_downstream_agg", config=None)
                ],
                "pull_from_upstream_agg_functions": [
                    FunctionCallDefn(key="missing_upstream_agg", config=None)
                ],
            }
        )
    nodes[0] = duped_node

    with pytest.raises(ValueError, match=escape_braces(expected_match)):
        _ = Graph(
            nodes=nodes,
            edges=edges,
            global_variables=global_variables,
            pull_methods=spy_pull_methods.as_dict(),
            agg_methods=spy_agg_methods.as_dict(),
        )


@pytest.mark.parametrize(
    "nodes, edges",
    [
        pytest.param(
            ["node00", "node01"],
            ["edge_node00->node01"],
            id="basic_graph",
        )
    ],
    indirect=["nodes", "edges"],
)
@pytest.mark.parametrize(
    "direction, expected_match",
    [
        pytest.param(
            "upstream",
            r"1 validation error for Graph\n  Value error, The following edges have invalid upstream node IDs: [(10, 'edge_node00->node01', 999)].\nThe following edges have invalid downstream node IDs: [].",
            id="upstream",
        ),
        pytest.param(
            "downstream",
            r"1 validation error for Graph\n  Value error, The following edges have invalid upstream node IDs: [].\nThe following edges have invalid downstream node IDs: [(10, 'edge_node00->node01', 999)].",
            id="downstream",
        ),
        pytest.param(
            "both",
            r"1 validation error for Graph\n  Value error, The following edges have invalid upstream node IDs: [(10, 'edge_node00->node01', 998)].\nThe following edges have invalid downstream node IDs: [(10, 'edge_node00->node01', 999)].",
            id="both",
        ),
    ],
)
def test_Graph_raises_ValueError_if_missing_node(
    nodes: list[Node[BaseVariables, PulledVariables, Metadata]],
    edges: list[Edge],
    global_variables: GlobalVariables,
    spy_agg_methods: SpyAggMethods,
    spy_pull_methods: SpyPullMethods,
    direction: str,
    expected_match: str,
) -> None:
    """Test that Graph validates edge node IDs reference existing nodes."""

    # Modify edge to reference non-existent node ID(s)
    if direction == "upstream":
        duped_edge = edges[0].model_copy(update={"upstream_node_id": 999})
    elif direction == "downstream":
        duped_edge = edges[0].model_copy(update={"downstream_node_id": 999})
    else:
        duped_edge = edges[0].model_copy(
            update={"upstream_node_id": 998, "downstream_node_id": 999}
        )
    edges[0] = duped_edge

    with pytest.raises(ValueError, match=escape_braces(expected_match)):
        _ = Graph(
            nodes=nodes,
            edges=edges,
            global_variables=global_variables,
            pull_methods=spy_pull_methods.as_dict(),
            agg_methods=spy_agg_methods.as_dict(),
        )


@pytest.mark.parametrize(
    "nodes, edges",
    [
        pytest.param(
            ["node00"],
            [],
            id="singe_node",
        )
    ],
    indirect=["nodes", "edges"],
)
def test_Graph_warns_if_orphan_node(
    nodes: list[Node[BaseVariables, PulledVariables, Metadata]],
    edges: list[Edge],
    global_variables: GlobalVariables,
    spy_agg_methods: SpyAggMethods,
    spy_pull_methods: SpyPullMethods,
    node01: Node[BaseVariables, PulledVariables, Metadata],
) -> None:
    """Test that Graph warns about orphaned nodes (nodes with no edges)."""

    # Test that a warning is raised with the expected message
    with pytest.warns(
        UserWarning,
        match=r"The following nodes have no edges \(orphaned nodes\): \[\(0, 'node00'\)\]",
    ):
        _ = Graph(
            nodes=nodes,
            edges=edges,
            global_variables=global_variables,
            pull_methods=spy_pull_methods.as_dict(),
            agg_methods=spy_agg_methods.as_dict(),
        )


@pytest.mark.parametrize(
    "nodes, edges, expected_node_ids, expected_edge_ids",
    [
        pytest.param(
            ["node00", "node01", "node02"],
            ["edge_node00->node01", "edge_node00->node02"],
            [0, 1, 2],
            [10, 30],
            id="sample0",
        ),
        pytest.param(
            ["node02", "node01", "node00"],
            ["edge_node00->node02", "edge_node00->node01"],
            [0, 1, 2],
            [10, 30],
            id="sample0_reversed",
        ),
    ],
    indirect=["nodes", "edges"],
)
def test_Graph_ids(
    graph: Graph[BaseVariables, PulledVariables, Metadata, GlobalVariables],
    expected_node_ids: list[int],
    expected_edge_ids: list[int],
) -> None:
    """Test output of node_ids and edge_ids."""
    assert graph.node_ids == expected_node_ids
    assert graph.edge_ids == expected_edge_ids


@pytest.mark.parametrize(
    "nodes, edges",
    [
        pytest.param(
            ["node00", "node01", "node02"],
            ["edge_node00->node01", "edge_node00->node02"],
            id="sample0",
        ),
    ],
    indirect=["nodes", "edges"],
)
def test_Graph_as_dict(
    graph: Graph[BaseVariables, PulledVariables, Metadata, GlobalVariables],
    node00: SpyNode,
    node01: SpyNode,
    node02: SpyNode,
    edge00_01: Edge,
    edge00_02: Edge,
) -> None:
    """Test behaviour of as_dict functions."""
    assert graph.nodes_as_dict == {
        0: node00,
        1: node01,
        2: node02,
    }
    assert graph.edges_as_dict == {
        10: edge00_01,
        30: edge00_02,
    }


@pytest.mark.parametrize(
    "nodes, edges, expected_root_node_ids, expected_leaf_node_ids",
    [
        pytest.param(
            ["node00", "node01", "node02"],
            ["edge_node00->node01", "edge_node00->node02"],
            [0],
            [1, 2],
            id="one_root_two_leaves",
        ),
        pytest.param(
            ["node00", "node01", "node02"],
            ["edge_node00->node02", "edge_node01->node02"],
            [0, 1],
            [2],
            id="two_roots_one_leaf",
        ),
        pytest.param(
            ["node00", "node01", "node02"],
            ["edge_node00->node01", "edge_node01->node02"],
            [0],
            [2],
            id="one_root_one_leaf",
        ),
    ],
    indirect=["nodes", "edges"],
)
def test_Graph_leaf_root_nodes(
    graph: Graph[BaseVariables, PulledVariables, Metadata, GlobalVariables],
    expected_root_node_ids: list[int],
    expected_leaf_node_ids: list[int],
) -> None:
    """Test behaviour of root_nodes and leaf_nodes."""

    root_node_ids = [_.id for _ in graph.root_nodes]
    assert root_node_ids == expected_root_node_ids

    leaf_node_ids = [_.id for _ in graph.leaf_nodes]
    assert leaf_node_ids == expected_leaf_node_ids


@pytest.mark.parametrize(
    "nodes, edges, expected_upstream, expected_downstream",
    [
        pytest.param(
            ["node00", "node01", "node02"],
            ["edge_node00->node01", "edge_node00->node02"],
            {
                0: [],
                1: [0],
                2: [0],
            },
            {
                0: [1, 2],
                1: [],
                2: [],
            },
            id="one_root_two_leaves",
        ),
        pytest.param(
            ["node00", "node01", "node02"],
            ["edge_node00->node02", "edge_node01->node02"],
            {
                0: [],
                1: [],
                2: [0, 1],
            },
            {
                0: [2],
                1: [2],
                2: [],
            },
            id="two_roots_one_leaf",
        ),
        pytest.param(
            ["node00", "node01", "node02"],
            ["edge_node00->node01", "edge_node01->node02"],
            {
                0: [],
                1: [0],
                2: [0, 1],
            },
            {0: [1, 2], 1: [2], 2: []},
            id="one_root_one_leaf",
        ),
    ],
    indirect=["nodes", "edges"],
)
def test_Graph_all_upstream_downstream_node_ids(
    graph: Graph[BaseVariables, PulledVariables, Metadata, GlobalVariables],
    expected_upstream: dict[int, list[int]],
    expected_downstream: dict[int, list[int]],
) -> None:

    assert graph.all_upstream_node_ids == expected_upstream
    assert graph.all_downstream_node_ids == expected_downstream


@pytest.mark.parametrize(
    "nodes, edges, expected_match",
    [
        pytest.param(
            ["node00", "node01", "node02"],
            ["edge_node00->node01", "edge_node01->node02", "edge_node02->node00"],
            r"Maximum recursion depth reached when identifying downstream nodes. This indicates that there are cyclic properties in your graph.",
            id="three_cyclic",
        ),
    ],
    indirect=["nodes", "edges"],
)
def test_Graph_raises_ValueError_if_cyclic(
    nodes: list[Node[BaseVariables, PulledVariables, Metadata]],
    edges: list[Edge],
    global_variables: GlobalVariables,
    spy_agg_methods: SpyAggMethods,
    spy_pull_methods: SpyPullMethods,
    expected_match: str,
) -> None:

    with pytest.raises(ValueError, match=escape_braces(expected_match)):
        _ = Graph(
            nodes=nodes,
            edges=edges,
            global_variables=global_variables,
            pull_methods=spy_pull_methods.as_dict(),
            agg_methods=spy_agg_methods.as_dict(),
        )


@pytest.mark.parametrize(
    "nodes, edges, expected_paths",
    [
        pytest.param(
            ["node00", "node01", "node02"],
            ["edge_node00->node01", "edge_node01->node02"],
            {
                0: [],
                1: [
                    [
                        PathObj(
                            node_id=0,
                            base_var0=10,
                            global_var0=75,
                            sharing_node_count=1,
                            config_var0="edge_node00->node01",
                        )
                    ]
                ],
                2: [
                    [
                        PathObj(
                            node_id=0,
                            base_var0=10,
                            global_var0=75,
                            sharing_node_count=1,
                            config_var0="edge_node00->node01",
                        ),
                        PathObj(
                            node_id=1,
                            base_var0=20,
                            global_var0=75,
                            sharing_node_count=1,
                            config_var0="edge_node01->node02",
                        ),
                    ]
                ],
            },
            id="one_root_one_leaf",
        ),
        pytest.param(
            ["node00", "node01", "node02", "node03"],
            [
                "edge_node00->node01",
                "edge_node00->node02",
                "edge_node01->node03",
                "edge_node02->node03",
            ],
            {
                0: [],
                1: [
                    [
                        PathObj(
                            node_id=0,
                            base_var0=10,
                            global_var0=75,
                            sharing_node_count=2,
                            config_var0="edge_node00->node01",
                        )
                    ]
                ],
                2: [
                    [
                        PathObj(
                            node_id=0,
                            base_var0=10,
                            global_var0=75,
                            sharing_node_count=2,
                            config_var0="edge_node00->node02",
                        )
                    ]
                ],
                3: [
                    [
                        PathObj(
                            node_id=0,
                            base_var0=10,
                            global_var0=75,
                            sharing_node_count=2,
                            config_var0="edge_node00->node01",
                        ),
                        PathObj(
                            node_id=1,
                            base_var0=20,
                            global_var0=75,
                            sharing_node_count=1,
                            config_var0="edge_node01->node03",
                        ),
                    ],
                    [
                        PathObj(
                            node_id=0,
                            base_var0=10,
                            global_var0=75,
                            sharing_node_count=2,
                            config_var0="edge_node00->node02",
                        ),
                        PathObj(
                            node_id=2,
                            base_var0=30,
                            global_var0=75,
                            sharing_node_count=1,
                            config_var0="edge_node02->node03",
                        ),
                    ],
                ],
            },
            id="two_paths_to_node03",
        ),
        pytest.param(
            ["node00", "node01", "node02", "node03"],
            [
                "edge_node00->node01",
                "edge_node01->node03",
                "edge_node02->node03",
            ],
            {
                0: [],
                1: [
                    [
                        PathObj(
                            node_id=0,
                            base_var0=10,
                            global_var0=75,
                            sharing_node_count=1,
                            config_var0="edge_node00->node01",
                        )
                    ]
                ],
                2: [],
                3: [
                    [
                        PathObj(
                            node_id=0,
                            base_var0=10,
                            global_var0=75,
                            sharing_node_count=1,
                            config_var0="edge_node00->node01",
                        ),
                        PathObj(
                            node_id=1,
                            base_var0=20,
                            global_var0=75,
                            sharing_node_count=1,
                            config_var0="edge_node01->node03",
                        ),
                    ],
                    [
                        PathObj(
                            node_id=2,
                            base_var0=30,
                            global_var0=75,
                            sharing_node_count=1,
                            config_var0="edge_node02->node03",
                        )
                    ],
                ],
            },
            id="two_root_nodes",
        ),
        pytest.param(
            ["node00", "node01", "node02", "node03"],
            [
                "edge_node00->node01",
                "edge_node00->node02",
                "edge_node01->node03",
            ],
            {
                0: [],
                1: [
                    [
                        PathObj(
                            node_id=0,
                            base_var0=10,
                            global_var0=75,
                            sharing_node_count=2,
                            config_var0="edge_node00->node01",
                        )
                    ]
                ],
                2: [
                    [
                        PathObj(
                            node_id=0,
                            base_var0=10,
                            global_var0=75,
                            sharing_node_count=2,
                            config_var0="edge_node00->node02",
                        )
                    ]
                ],
                3: [
                    [
                        PathObj(
                            node_id=0,
                            base_var0=10,
                            global_var0=75,
                            sharing_node_count=2,
                            config_var0="edge_node00->node01",
                        ),
                        PathObj(
                            node_id=1,
                            base_var0=20,
                            global_var0=75,
                            sharing_node_count=1,
                            config_var0="edge_node01->node03",
                        ),
                    ]
                ],
            },
            id="two_leaf_nodes",
        ),
    ],
    indirect=["nodes", "edges"],
)
def test_Graph_pull_from_upstream(
    graph: Graph[BaseVariables, PulledVariables, Metadata, GlobalVariables],
    expected_paths: dict[int, list[list[PathObj]]],
) -> None:
    """Test function of `pull_from_upstream`."""

    original_graph = deepcopy(graph)
    new_graph = graph.pull_from_upstream()

    # assert that paths are as expected
    paths = {_.id: _.pulled_variables["path_from_upstream"] for _ in new_graph.nodes}
    assert paths == expected_paths

    # test that graph is immutable
    for node_id in original_graph.node_ids:
        assert original_graph.nodes_as_dict[node_id] == graph.nodes_as_dict[node_id]

    for edge_id in original_graph.edge_ids:
        assert original_graph.edges_as_dict[edge_id] == graph.edges_as_dict[edge_id]

    # assert that a new graph is made
    assert new_graph is not graph

    # assert that base variables and metadata don't change
    for node_id in graph.node_ids:
        assert (
            graph.nodes_as_dict[node_id].base_variables
            == new_graph.nodes_as_dict[node_id].base_variables
        )
        assert (
            graph.nodes_as_dict[node_id].metadata
            == new_graph.nodes_as_dict[node_id].metadata
        )

    # edges don't change
    assert new_graph.edges == graph.edges


@pytest.mark.parametrize(
    "nodes, edges, expected_paths",
    [
        pytest.param(
            ["node00", "node01", "node02"],
            ["edge_node00->node01", "edge_node01->node02"],
            {
                0: [
                    [
                        PathObj(
                            node_id=2,
                            base_var0=30,
                            global_var0=75,
                            sharing_node_count=1,
                            config_var0="edge_node01->node02",
                        ),
                        PathObj(
                            node_id=1,
                            base_var0=20,
                            global_var0=75,
                            sharing_node_count=1,
                            config_var0="edge_node00->node01",
                        ),
                    ]
                ],
                1: [
                    [
                        PathObj(
                            node_id=2,
                            base_var0=30,
                            global_var0=75,
                            sharing_node_count=1,
                            config_var0="edge_node01->node02",
                        )
                    ]
                ],
                2: [],
            },
            id="one_root_one_leaf",
        ),
        pytest.param(
            ["node00", "node01", "node02", "node03"],
            [
                "edge_node00->node01",
                "edge_node00->node02",
                "edge_node01->node03",
                "edge_node02->node03",
            ],
            {
                0: [
                    [
                        PathObj(
                            node_id=3,
                            base_var0=40,
                            global_var0=75,
                            sharing_node_count=2,
                            config_var0="edge_node01->node03",
                        ),
                        PathObj(
                            node_id=1,
                            base_var0=20,
                            global_var0=75,
                            sharing_node_count=1,
                            config_var0="edge_node00->node01",
                        ),
                    ],
                    [
                        PathObj(
                            node_id=3,
                            base_var0=40,
                            global_var0=75,
                            sharing_node_count=2,
                            config_var0="edge_node02->node03",
                        ),
                        PathObj(
                            node_id=2,
                            base_var0=30,
                            global_var0=75,
                            sharing_node_count=1,
                            config_var0="edge_node00->node02",
                        ),
                    ],
                ],
                1: [
                    [
                        PathObj(
                            node_id=3,
                            base_var0=40,
                            global_var0=75,
                            sharing_node_count=2,
                            config_var0="edge_node01->node03",
                        )
                    ]
                ],
                2: [
                    [
                        PathObj(
                            node_id=3,
                            base_var0=40,
                            global_var0=75,
                            sharing_node_count=2,
                            config_var0="edge_node02->node03",
                        )
                    ]
                ],
                3: [],
            },
            id="two_paths_to_node03",
        ),
        pytest.param(
            ["node00", "node01", "node02", "node03"],
            [
                "edge_node00->node01",
                "edge_node01->node03",
                "edge_node02->node03",
            ],
            {
                0: [
                    [
                        PathObj(
                            node_id=3,
                            base_var0=40,
                            global_var0=75,
                            sharing_node_count=2,
                            config_var0="edge_node01->node03",
                        ),
                        PathObj(
                            node_id=1,
                            base_var0=20,
                            global_var0=75,
                            sharing_node_count=1,
                            config_var0="edge_node00->node01",
                        ),
                    ]
                ],
                1: [
                    [
                        PathObj(
                            node_id=3,
                            base_var0=40,
                            global_var0=75,
                            sharing_node_count=2,
                            config_var0="edge_node01->node03",
                        )
                    ]
                ],
                2: [
                    [
                        PathObj(
                            node_id=3,
                            base_var0=40,
                            global_var0=75,
                            sharing_node_count=2,
                            config_var0="edge_node02->node03",
                        )
                    ]
                ],
                3: [],
            },
            id="two_root_nodes",
        ),
        pytest.param(
            ["node00", "node01", "node02", "node03"],
            [
                "edge_node00->node01",
                "edge_node00->node02",
                "edge_node01->node03",
            ],
            {
                0: [
                    [
                        PathObj(
                            node_id=3,
                            base_var0=40,
                            global_var0=75,
                            sharing_node_count=1,
                            config_var0="edge_node01->node03",
                        ),
                        PathObj(
                            node_id=1,
                            base_var0=20,
                            global_var0=75,
                            sharing_node_count=1,
                            config_var0="edge_node00->node01",
                        ),
                    ],
                    [
                        PathObj(
                            node_id=2,
                            base_var0=30,
                            global_var0=75,
                            sharing_node_count=1,
                            config_var0="edge_node00->node02",
                        )
                    ],
                ],
                1: [
                    [
                        PathObj(
                            node_id=3,
                            base_var0=40,
                            global_var0=75,
                            sharing_node_count=1,
                            config_var0="edge_node01->node03",
                        )
                    ]
                ],
                2: [],
                3: [],
            },
            id="two_leaf_nodes",
        ),
    ],
    indirect=["nodes", "edges"],
)
def test_Graph_pull_from_downstream(
    graph: Graph[BaseVariables, PulledVariables, Metadata, GlobalVariables],
    expected_paths: dict[int, list[list[PathObj]]],
) -> None:
    """Test function of `pull_from_downstream`."""

    original_graph = deepcopy(graph)
    new_graph = graph.pull_from_downstream()

    # assert that paths are as expected
    paths = {_.id: _.pulled_variables["path_from_downstream"] for _ in new_graph.nodes}
    assert paths == expected_paths

    # test that graph is immutable
    for node_id in original_graph.node_ids:
        assert original_graph.nodes_as_dict[node_id] == graph.nodes_as_dict[node_id]

    for edge_id in original_graph.edge_ids:
        assert original_graph.edges_as_dict[edge_id] == graph.edges_as_dict[edge_id]

    # assert that a new graph is made
    assert new_graph is not graph

    # assert that base variables and metadata don't change
    for node_id in graph.node_ids:
        assert (
            graph.nodes_as_dict[node_id].base_variables
            == new_graph.nodes_as_dict[node_id].base_variables
        )
        assert (
            graph.nodes_as_dict[node_id].metadata
            == new_graph.nodes_as_dict[node_id].metadata
        )

    # edges don't change
    assert new_graph.edges == graph.edges
