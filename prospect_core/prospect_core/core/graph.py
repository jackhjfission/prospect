import warnings
from copy import deepcopy
from functools import cached_property
from typing import (
    Annotated,
    Any,
    Generic,
    Mapping,
    Protocol,
    Self,
    Sequence,
    TypeVar,
    runtime_checkable,
)

from pydantic import AfterValidator, BaseModel, model_validator

# TypeVar for dict-like types, particularly TypedDict subclasses
# Using Mapping as the bound since TypedDict is compatible with Mapping
BaseVariablesT = TypeVar("BaseVariablesT", bound=Mapping[str, Any], contravariant=True)
PulledVariablesT = TypeVar("PulledVariablesT", bound=Mapping[str, Any])
MetadataT = TypeVar("MetadataT", bound=Mapping[str, Any], contravariant=True)
GlobalVariablesT = TypeVar(
    "GlobalVariablesT", bound=Mapping[str, Any], contravariant=True
)


@runtime_checkable
class PullMethod(
    Protocol, Generic[BaseVariablesT, PulledVariablesT, MetadataT, GlobalVariablesT]
):
    """Protocol for methods that pull variables from connected nodes via edges.

    A pull method retrieves data from a neighboring node (either upstream or downstream)
    through an edge connection, returning the pulled variables.
    """

    def __call__(
        self,
        base_variables: BaseVariablesT,
        pulled_variables: PulledVariablesT,
        metadata: MetadataT,
        global_variables: GlobalVariablesT,
        sharing_node_count: int,
        config: Any,
    ) -> PulledVariablesT: ...


@runtime_checkable
class AggregationMethod(
    Protocol, Generic[BaseVariablesT, PulledVariablesT, MetadataT, GlobalVariablesT]
):
    """Protocol for methods that aggregate pulled variables into a node.

    An aggregation method takes a list of pulled variables from multiple edges
    and combines them to create a new set of pulled variables.
    """

    def __call__(
        self,
        base_variables: BaseVariablesT,
        pulled_variables: PulledVariablesT,
        metadata: MetadataT,
        global_variables: GlobalVariablesT,
        pulled_variables_collection: list[PulledVariablesT],
        config: Any,
    ) -> PulledVariablesT: ...


class HasIdAndName(Protocol):
    """Protocol for objects that have both an id and name property."""

    @property
    def id(self) -> int: ...

    @property
    def name(self) -> str: ...


def _validate_id_and_name_unique(value: list[HasIdAndName]) -> list[HasIdAndName]:
    """Validate that all items in the list have unique IDs and names.

    Args:
        value: List of items that have id and name properties.

    Returns:
        The input list if validation passes.

    Raises:
        ValueError: If duplicate IDs or names are found.
    """
    id_v_dict: dict[int, list[tuple[int, str]]] = {_.id: [] for _ in value}
    for v in value:
        id_v_dict[v.id].append((v.id, v.name))
    dups_ids = {k: v for k, v in id_v_dict.items() if len(v) > 1}

    name_v_dict: dict[str, list[tuple[int, str]]] = {_.name: [] for _ in value}
    for v in value:
        name_v_dict[v.name].append((v.id, v.name))
    dups_names = {k: v for k, v in name_v_dict.items() if len(v) > 1}

    if dups_ids and not dups_names:
        raise ValueError(f"Duplicated ids: {dups_ids}")

    if dups_names and not dups_ids:
        raise ValueError(f"Duplicated names: {dups_names}")

    if dups_names and dups_ids:
        raise ValueError(
            f"Duplicated ids: {dups_ids}.\n" f"Duplicated names: {dups_names}.\n",
        )

    return value


def _validate_no_duped_edges(edges: list["Edge"]) -> list["Edge"]:
    """Validate that no duplicate edges exist and the graph is acyclic.

    Checks for:
    - Duplicate edges in the same direction (same upstream and downstream node pair)
    - Bidirectional edges that would create cycles

    Args:
        edges: List of edges to validate.

    Returns:
        The input list if validation passes.

    Raises:
        ValueError: If duplicate or bidirectional edges are found.
    """
    # Track edges by (upstream_node_id, downstream_node_id) tuple
    seen_edges: dict[tuple[int, int], list[tuple[int, str]]] = {}
    duplicate_same_direction = []
    bidirectional_edges = []

    for edge in edges:
        edge_tuple = (edge.upstream_node_id, edge.downstream_node_id)
        reverse_tuple = (edge.downstream_node_id, edge.upstream_node_id)

        # Check for duplicate in same direction
        if edge_tuple in seen_edges:
            duplicate_same_direction.append((edge.id, edge.name))
        else:
            seen_edges[edge_tuple] = []

        seen_edges[edge_tuple].append((edge.id, edge.name))

        # Check for bidirectional edge (reverse direction already exists)
        if reverse_tuple in seen_edges:
            bidirectional_edges.append((edge.id, edge.name))

    if duplicate_same_direction or bidirectional_edges:
        error_msg = ""
        if duplicate_same_direction:
            error_msg += (
                f"Duplicate edges in same direction: {duplicate_same_direction}.\n"
            )
        if bidirectional_edges:
            error_msg += f"Bidirectional edges found (violates acyclic property): {bidirectional_edges}.\n"
        raise ValueError(error_msg.strip())

    return edges


class FunctionCallDefn(BaseModel):
    """Definition of a function call with its key and configuration.

    Used to specify which function to apply during data transfer operations
    along with any configuration parameters needed for that function.

    Attributes:
        key: String key identifying the function in the methods dictionary.
        config: Configuration object to be passed to the function when called.
    """

    key: str
    config: Any


class Node(BaseModel, Generic[BaseVariablesT, PulledVariablesT, MetadataT]):
    """Represents a node in a directed acyclic graph.

    A node stores base variables, pulled variables from connected nodes,
    metadata, and configuration for aggregation methods.

    Attributes:
        id: Unique integer identifier for the node.
        name: Unique string name for the node.
        base_variables: The node's core data.
        pulled_variables: Variables pulled from connected nodes via edges.
        metadata: Additional metadata associated with the node.
        pull_from_downstream_agg_functions: List of aggregation functions to apply when pulling from downstream.
        pull_from_upstream_agg_functions: List of aggregation functions to apply when pulling from upstream.
    """

    model_config = {"frozen": True}

    id: int
    name: str
    base_variables: BaseVariablesT
    pulled_variables: PulledVariablesT
    metadata: MetadataT
    pull_from_downstream_agg_functions: list[FunctionCallDefn]
    pull_from_upstream_agg_functions: list[FunctionCallDefn]


class Edge(BaseModel):
    """Represents a directed edge connecting two nodes in a graph.

    An edge defines the connection between an upstream node and a downstream node,
    along with the methods to use for pulling data in each direction.

    Attributes:
        id: Unique integer identifier for the edge.
        name: Unique string name for the edge.
        downstream_node_id: ID of the node receiving data through this edge.
        upstream_node_id: ID of the node providing data through this edge.
        pull_from_downstream_functions: List of pull functions to apply when pulling from downstream.
        pull_from_upstream_functions: List of pull functions to apply when pulling from upstream.
    """

    model_config = {"frozen": True}

    id: int
    name: str
    downstream_node_id: int
    upstream_node_id: int
    pull_from_downstream_functions: list[FunctionCallDefn]
    pull_from_upstream_functions: list[FunctionCallDefn]

    @model_validator(mode="after")
    def _no_dup_node_ids(self) -> Self:
        """Validate that upstream and downstream node IDs are different to prevent self-loops."""
        if self.downstream_node_id == self.upstream_node_id:
            raise ValueError(f"edge: {self.id, self.name} has a cyclical dependency.")
        return self


class Graph(
    BaseModel, Generic[BaseVariablesT, PulledVariablesT, MetadataT, GlobalVariablesT]
):
    """Represents a directed acyclic graph (DAG) with nodes and edges.

    The Graph class manages a collection of nodes connected by edges. It enforces
    several constraints:
    - Node and edge IDs and names must be unique
    - No duplicate or bidirectional edges (maintains acyclic property)
    - All edge node IDs must reference existing nodes

    The GlobalVariablesT type parameter is maintained for type-checking pull/agg methods
    but global variables are passed at runtime to pull_from_upstream/pull_from_downstream.

    Attributes:
        nodes: Sequence of Node objects in the graph.
        edges: Sequence of Edge objects connecting the nodes.
    """

    model_config = {"arbitrary_types_allowed": True}

    nodes: Annotated[
        Sequence[Node[BaseVariablesT, PulledVariablesT, MetadataT]],
        AfterValidator(_validate_id_and_name_unique),
    ]
    edges: Annotated[
        Sequence[Edge],
        AfterValidator(_validate_id_and_name_unique),
        AfterValidator(_validate_no_duped_edges),
    ]

    def _validate_function_keys(
        self,
        pull_methods: dict[
            str,
            PullMethod[BaseVariablesT, PulledVariablesT, MetadataT, GlobalVariablesT],
        ],
        agg_methods: dict[
            str,
            AggregationMethod[
                BaseVariablesT, PulledVariablesT, MetadataT, GlobalVariablesT
            ],
        ],
    ) -> None:
        """Validate that all function keys in nodes and edges exist in provided dictionaries.

        Args:
            pull_methods: Dictionary of pull methods to validate against.
            agg_methods: Dictionary of aggregation methods to validate against.

        Raises:
            ValueError: If any function keys are missing from the provided dictionaries.
        """
        pull_keys = pull_methods.keys()
        missing_upstream_keys: list[tuple[int, str, str]] = []
        for edge in self.edges:
            for func_defn in edge.pull_from_upstream_functions:
                if func_defn.key not in pull_keys:
                    missing_upstream_keys.append((edge.id, edge.name, func_defn.key))

        missing_downstream_keys: list[tuple[int, str, str]] = []
        for edge in self.edges:
            for func_defn in edge.pull_from_downstream_functions:
                if func_defn.key not in pull_keys:
                    missing_downstream_keys.append((edge.id, edge.name, func_defn.key))

        if missing_upstream_keys or missing_downstream_keys:
            raise ValueError(
                "The following edges have missing upstream keys: "
                f"{missing_upstream_keys}.\n"
                "The following edges have missing downstream keys: "
                f"{missing_downstream_keys}.\n"
            )

        agg_keys = agg_methods.keys()
        missing_downstream_agg_keys: list[tuple[int, str, str]] = []
        for node in self.nodes:
            for func_defn in node.pull_from_downstream_agg_functions:
                if func_defn.key not in agg_keys:
                    missing_downstream_agg_keys.append(
                        (node.id, node.name, func_defn.key)
                    )

        missing_upstream_agg_keys: list[tuple[int, str, str]] = []
        for node in self.nodes:
            for func_defn in node.pull_from_upstream_agg_functions:
                if func_defn.key not in agg_keys:
                    missing_upstream_agg_keys.append(
                        (node.id, node.name, func_defn.key)
                    )

        if missing_downstream_agg_keys or missing_upstream_agg_keys:
            raise ValueError(
                "The following nodes have missing downstream aggregation keys: "
                f"{missing_downstream_agg_keys}.\n"
                "The following nodes have missing upstream aggregation keys: "
                f"{missing_upstream_agg_keys}.\n"
            )

    @model_validator(mode="after")
    def _validate_edge_node_ids(self) -> Self:
        """Validate that all edge node IDs reference existing nodes in the graph."""
        node_ids = {node.id for node in self.nodes}
        edges_with_invalid_upstream_node_ids: list[Edge] = []
        for edge in self.edges:
            if edge.upstream_node_id not in node_ids:
                edges_with_invalid_upstream_node_ids.append(edge)

        edges_with_invalid_downstream_node_ids: list[Edge] = []
        for edge in self.edges:
            if edge.downstream_node_id not in node_ids:
                edges_with_invalid_downstream_node_ids.append(edge)

        if (
            edges_with_invalid_upstream_node_ids
            or edges_with_invalid_downstream_node_ids
        ):
            raise ValueError(
                "The following edges have invalid upstream node IDs: "
                f"{[(edge.id, edge.name, edge.upstream_node_id) for edge in edges_with_invalid_upstream_node_ids]}.\n"
                "The following edges have invalid downstream node IDs: "
                f"{[(edge.id, edge.name, edge.downstream_node_id) for edge in edges_with_invalid_downstream_node_ids]}.\n"
            )

        return self

    @model_validator(mode="after")
    def _warn_orphaned_nodes(self) -> Self:
        """Warn about orphaned nodes (nodes with no edges connected to them)."""
        # Find all node IDs that appear in edges (either as upstream or downstream)
        nodes_with_edges = set()
        for edge in self.edges:
            nodes_with_edges.add(edge.upstream_node_id)
            nodes_with_edges.add(edge.downstream_node_id)

        # Find orphaned nodes (nodes with no edges)
        orphaned_nodes: list[Node[BaseVariablesT, PulledVariablesT, MetadataT]] = []
        for node in self.nodes:
            if node.id not in nodes_with_edges:
                orphaned_nodes.append(node)

        if orphaned_nodes:
            warnings.warn(
                "The following nodes have no edges (orphaned nodes): "
                f"{[(node.id, node.name) for node in orphaned_nodes]}",
                UserWarning,
                stacklevel=2,
            )

        return self

    @model_validator(mode="after")
    def _validate_acyclic(self) -> Self:
        """Validate that the graph is acyclic by attempting to compute all node dependencies.

        Recursively computes upstream and downstream node IDs for all nodes. If cycles exist,
        this will trigger a RecursionError, which is caught and converted to a descriptive
        ValueError.

        Raises:
            ValueError: If cycles are detected in the graph structure.
        """
        try:
            _ = self.all_upstream_node_ids
        except RecursionError:
            raise ValueError(
                "Maximum recursion depth reached when identifying downstream nodes. "
                "This indicates that there are cyclic properties in your graph."
            )

        try:
            _ = self.all_downstream_node_ids
        except RecursionError:
            raise ValueError(
                "Maximum recursion depth reached when identifying upstream nodes. "
                "This indicates that there are cyclic properties in your graph."
            )

        return self

    @cached_property
    def node_ids(self) -> list[int]:
        """Return a sorted list of all node IDs in the graph."""
        return sorted([_.id for _ in self.nodes])

    @cached_property
    def edge_ids(self) -> list[int]:
        """Return a sorted list of all edge IDs in the graph."""
        return sorted([_.id for _ in self.edges])

    @cached_property
    def nodes_as_dict(
        self,
    ) -> dict[int, Node[BaseVariablesT, PulledVariablesT, MetadataT]]:
        """Return a dictionary mapping node IDs to Node objects."""
        return {_.id: _ for _ in self.nodes}

    @cached_property
    def edges_as_dict(self) -> dict[int, Edge]:
        """Return a dictionary mapping edge IDs to Edge objects."""
        return {_.id: _ for _ in self.edges}

    @cached_property
    def root_nodes(
        self,
    ) -> list[Node[BaseVariablesT, PulledVariablesT, MetadataT]]:
        """Return nodes with no incoming edges (never appear as downstream_node_id)."""
        # find nodes with no edges pointing upstream (eg, they are never present in downstream_node_id)
        # these are the root nodes
        non_root_node_ids = {_.downstream_node_id for _ in self.edges}
        root_node_ids = set(self.node_ids) - non_root_node_ids
        return [_ for _ in self.nodes if _.id in root_node_ids]

    @cached_property
    def leaf_nodes(
        self,
    ) -> list[Node[BaseVariablesT, PulledVariablesT, MetadataT]]:
        """Return nodes with no outgoing edges (never appear as upstream_node_id)."""
        # find nodes with no edges pointing downstream (eg, they are never present in upstream_node_id)
        # these are the leaf nodes
        non_leaf_node_ids = {_.upstream_node_id for _ in self.edges}
        leaf_node_ids = set(self.node_ids) - non_leaf_node_ids
        return [_ for _ in self.nodes if _.id in leaf_node_ids]

    def _discover_upstream(self, node_id: int) -> list[int]:
        """Recursively discover all upstream nodes connected to this node_id.

        Traverses the graph recursively following edges where this node is downstream,
        collecting all ancestor node IDs in the dependency chain.

        Args:
            node_id: the node id for which to discover upstream nodes.

        Returns:
            Sorted list of unique node IDs for all upstream nodes.
        """
        edges = [_ for _ in self.edges if _.downstream_node_id == node_id]
        upstream_nodes: list[int] = []
        for edge in edges:
            output = self._discover_upstream(node_id=edge.upstream_node_id)
            output.append(edge.upstream_node_id)
            upstream_nodes.extend(output)
        return sorted(set(upstream_nodes))

    @cached_property
    def all_upstream_node_ids(self) -> dict[int, list[int]]:
        """Return mapping of each node ID to all its upstream (ancestor) node IDs."""
        return {_.id: self._discover_upstream(node_id=_.id) for _ in self.nodes}

    def _discover_downstream(self, node_id: int) -> list[int]:
        """Recursively discover all downstream nodes connected to this node_id.

        Traverses the graph recursively following edges where this node is upstream,
        collecting all descendant node IDs in the dependency chain.

        Args:
            node_id: the node id for which to discover downstream nodes.

        Returns:
            Sorted list of unique node IDs for all downstream nodes.
        """
        edges = [_ for _ in self.edges if _.upstream_node_id == node_id]
        downstream_nodes: list[int] = []
        for edge in edges:
            output = self._discover_downstream(node_id=edge.downstream_node_id)
            output.append(edge.downstream_node_id)
            downstream_nodes.extend(output)
        return sorted(set(downstream_nodes))

    @cached_property
    def all_downstream_node_ids(self) -> dict[int, list[int]]:
        """Return mapping of each node ID to all its downstream (descendant) node IDs."""
        return {_.id: self._discover_downstream(node_id=_.id) for _ in self.nodes}

    def _pull_from_upstream_recursive(
        self,
        node_id: int,
        pulled: dict[int, Node[BaseVariablesT, PulledVariablesT, MetadataT]],
        global_variables: GlobalVariablesT,
        pull_methods: dict[
            str,
            PullMethod[BaseVariablesT, PulledVariablesT, MetadataT, GlobalVariablesT],
        ],
        agg_methods: dict[
            str,
            AggregationMethod[
                BaseVariablesT, PulledVariablesT, MetadataT, GlobalVariablesT
            ],
        ],
    ) -> None:
        """Recursively pull data from upstream nodes for a given node.

        This method processes a node by first recursively processing all its upstream
        nodes, then applying pull functions from edges and aggregation functions to
        update the node's pulled_variables.

        Args:
            node_id: ID of the node to process.
            pulled: Dictionary tracking already processed nodes to avoid reprocessing.
            global_variables: Global variables accessible to all pull and aggregation functions.
            pull_methods: Dictionary mapping method keys to pull method implementations.
            agg_methods: Dictionary mapping method keys to aggregation method implementations.
        """
        if node_id in pulled:
            return

        node = self.nodes_as_dict[node_id]
        upstream_edges = [_ for _ in self.edges if _.downstream_node_id == node_id]
        pulled_variables_collection: list[PulledVariablesT] = []
        for edge in upstream_edges:

            self._pull_from_upstream_recursive(
                node_id=edge.upstream_node_id,
                pulled=pulled,
                global_variables=global_variables,
                pull_methods=pull_methods,
                agg_methods=agg_methods,
            )
            upstream_node = pulled[edge.upstream_node_id]

            pulled_variables_collection.append(
                self._apply_upstream_pull_functions(
                    edge=edge,
                    node=upstream_node,
                    global_variables=global_variables,
                    pull_methods=pull_methods,
                )
            )

        new_node = self._apply_upstream_agg_functions(
            node=node,
            pulled_variables_collection=pulled_variables_collection,
            global_variables=global_variables,
            agg_methods=agg_methods,
        )
        pulled[new_node.id] = new_node

    def _apply_upstream_pull_functions(
        self,
        edge: Edge,
        node: Node[BaseVariablesT, PulledVariablesT, MetadataT],
        global_variables: GlobalVariablesT,
        pull_methods: dict[
            str,
            PullMethod[BaseVariablesT, PulledVariablesT, MetadataT, GlobalVariablesT],
        ],
    ) -> PulledVariablesT:
        """Apply pull functions from an edge to transform pulled variables from an upstream node.

        Sequentially applies all pull functions defined on the edge to the node's pulled
        variables, passing along the node's base variables, metadata, and global variables.

        Args:
            edge: The edge containing the pull functions to apply.
            node: The upstream node whose pulled variables will be transformed.
            global_variables: Global variables accessible to all pull functions.
            pull_methods: Dictionary mapping method keys to pull method implementations.

        Returns:
            The transformed pulled variables after applying all pull functions.
        """
        pulled_variables = deepcopy(node.pulled_variables)
        sharing_node_count = len(
            [_ for _ in self.edges if _.upstream_node_id == node.id]
        )
        for func_def in edge.pull_from_upstream_functions:
            function = pull_methods[func_def.key]
            pulled_variables = function(
                base_variables=node.base_variables,
                pulled_variables=pulled_variables,
                metadata=node.metadata,
                global_variables=global_variables,
                sharing_node_count=sharing_node_count,
                config=func_def.config,
            )
        return pulled_variables

    def _apply_upstream_agg_functions(
        self,
        node: Node[BaseVariablesT, PulledVariablesT, MetadataT],
        pulled_variables_collection: list[PulledVariablesT],
        global_variables: GlobalVariablesT,
        agg_methods: dict[
            str,
            AggregationMethod[
                BaseVariablesT, PulledVariablesT, MetadataT, GlobalVariablesT
            ],
        ],
    ) -> Node[BaseVariablesT, PulledVariablesT, MetadataT]:
        """Apply aggregation functions to a node using collected pulled variables from upstream.

        Sequentially applies all aggregation functions defined on the node to combine
        pulled variables from multiple upstream edges into a single set of pulled variables.

        Args:
            node: The node to apply aggregation functions to.
            pulled_variables_collection: List of pulled variables from all upstream edges.
            global_variables: Global variables accessible to all aggregation functions.
            agg_methods: Dictionary mapping method keys to aggregation method implementations.

        Returns:
            A new Node instance with updated pulled_variables after aggregation.
        """
        pulled_variables = deepcopy(node.pulled_variables)
        for func_def in node.pull_from_upstream_agg_functions:
            function = agg_methods[func_def.key]
            pulled_variables = function(
                base_variables=node.base_variables,
                pulled_variables=pulled_variables,
                metadata=node.metadata,
                global_variables=global_variables,
                pulled_variables_collection=pulled_variables_collection,
                config=func_def.config,
            )
        return node.model_copy(update={"pulled_variables": pulled_variables})

    def pull_from_upstream(
        self,
        global_variables: GlobalVariablesT,
        pull_methods: dict[
            str,
            PullMethod[BaseVariablesT, PulledVariablesT, MetadataT, GlobalVariablesT],
        ],
        agg_methods: dict[
            str,
            AggregationMethod[
                BaseVariablesT, PulledVariablesT, MetadataT, GlobalVariablesT
            ],
        ],
    ) -> "Graph[BaseVariablesT, PulledVariablesT, MetadataT, GlobalVariablesT]":
        """Pull data from upstream nodes for all leaf nodes in the graph.

        Starting from leaf nodes (nodes with no outgoing edges), recursively processes
        all upstream dependencies, applying pull functions and aggregation functions to
        propagate data through the graph.

        Args:
            global_variables: Global variables accessible to all nodes and edges.
            pull_methods: Dictionary mapping method keys to pull method implementations.
            agg_methods: Dictionary mapping method keys to aggregation method implementations.

        Returns:
            A new Graph instance with updated nodes containing pulled variables from upstream.

        Raises:
            ValueError: If any function keys referenced in nodes/edges don't exist in the provided dictionaries.
        """
        # Validate that all function keys exist before processing
        self._validate_function_keys(pull_methods, agg_methods)

        pulled_from_upstream: dict[
            int, Node[BaseVariablesT, PulledVariablesT, MetadataT]
        ] = {}
        for node in self.leaf_nodes:
            self._pull_from_upstream_recursive(
                node_id=node.id,
                pulled=pulled_from_upstream,
                global_variables=global_variables,
                pull_methods=pull_methods,
                agg_methods=agg_methods,
            )

        return self.model_copy(update={"nodes": list(pulled_from_upstream.values())})

    def _pull_from_downstream_recursive(
        self,
        node_id: int,
        pulled: dict[int, Node[BaseVariablesT, PulledVariablesT, MetadataT]],
        global_variables: GlobalVariablesT,
        pull_methods: dict[
            str,
            PullMethod[BaseVariablesT, PulledVariablesT, MetadataT, GlobalVariablesT],
        ],
        agg_methods: dict[
            str,
            AggregationMethod[
                BaseVariablesT, PulledVariablesT, MetadataT, GlobalVariablesT
            ],
        ],
    ) -> None:
        """Recursively pull data from downstream nodes for a given node.

        This method processes a node by first recursively processing all its downstream
        nodes, then applying pull functions from edges and aggregation functions to
        update the node's pulled_variables.

        Args:
            node_id: ID of the node to process.
            pulled: Dictionary tracking already processed nodes to avoid reprocessing.
            global_variables: Global variables accessible to all pull and aggregation functions.
            pull_methods: Dictionary mapping method keys to pull method implementations.
            agg_methods: Dictionary mapping method keys to aggregation method implementations.
        """
        if node_id in pulled:
            return

        node = self.nodes_as_dict[node_id]
        downstream_edges = [_ for _ in self.edges if _.upstream_node_id == node_id]
        pulled_variables_collection: list[PulledVariablesT] = []
        for edge in downstream_edges:

            self._pull_from_downstream_recursive(
                node_id=edge.downstream_node_id,
                pulled=pulled,
                global_variables=global_variables,
                pull_methods=pull_methods,
                agg_methods=agg_methods,
            )
            downstream_node = pulled[edge.downstream_node_id]

            pulled_variables_collection.append(
                self._apply_downstream_pull_functions(
                    edge=edge,
                    node=downstream_node,
                    global_variables=global_variables,
                    pull_methods=pull_methods,
                )
            )

        new_node = self._apply_downstream_agg_functions(
            node=node,
            pulled_variables_collection=pulled_variables_collection,
            global_variables=global_variables,
            agg_methods=agg_methods,
        )
        pulled[new_node.id] = new_node

    def _apply_downstream_pull_functions(
        self,
        edge: Edge,
        node: Node[BaseVariablesT, PulledVariablesT, MetadataT],
        global_variables: GlobalVariablesT,
        pull_methods: dict[
            str,
            PullMethod[BaseVariablesT, PulledVariablesT, MetadataT, GlobalVariablesT],
        ],
    ) -> PulledVariablesT:
        """Apply pull functions from an edge to transform pulled variables from a downstream node.

        Sequentially applies all pull functions defined on the edge to the node's pulled
        variables, passing along the node's base variables, metadata, and global variables.

        Args:
            edge: The edge containing the pull functions to apply.
            node: The downstream node whose pulled variables will be transformed.
            global_variables: Global variables accessible to all pull functions.
            pull_methods: Dictionary mapping method keys to pull method implementations.

        Returns:
            The transformed pulled variables after applying all pull functions.
        """
        pulled_variables = deepcopy(node.pulled_variables)
        sharing_node_count = len(
            [_ for _ in self.edges if _.downstream_node_id == node.id]
        )
        for func_def in edge.pull_from_downstream_functions:
            function = pull_methods[func_def.key]
            pulled_variables = function(
                base_variables=node.base_variables,
                pulled_variables=pulled_variables,
                metadata=node.metadata,
                global_variables=global_variables,
                sharing_node_count=sharing_node_count,
                config=func_def.config,
            )
        return pulled_variables

    def _apply_downstream_agg_functions(
        self,
        node: Node[BaseVariablesT, PulledVariablesT, MetadataT],
        pulled_variables_collection: list[PulledVariablesT],
        global_variables: GlobalVariablesT,
        agg_methods: dict[
            str,
            AggregationMethod[
                BaseVariablesT, PulledVariablesT, MetadataT, GlobalVariablesT
            ],
        ],
    ) -> Node[BaseVariablesT, PulledVariablesT, MetadataT]:
        """Apply aggregation functions to a node using collected pulled variables from downstream.

        Sequentially applies all aggregation functions defined on the node to combine
        pulled variables from multiple downstream edges into a single set of pulled variables.

        Args:
            node: The node to apply aggregation functions to.
            pulled_variables_collection: List of pulled variables from all downstream edges.
            global_variables: Global variables accessible to all aggregation functions.
            agg_methods: Dictionary mapping method keys to aggregation method implementations.

        Returns:
            A new Node instance with updated pulled_variables after aggregation.
        """
        pulled_variables = deepcopy(node.pulled_variables)
        for func_def in node.pull_from_downstream_agg_functions:
            function = agg_methods[func_def.key]
            pulled_variables = function(
                base_variables=node.base_variables,
                pulled_variables=pulled_variables,
                metadata=node.metadata,
                global_variables=global_variables,
                pulled_variables_collection=pulled_variables_collection,
                config=func_def.config,
            )
        return node.model_copy(update={"pulled_variables": pulled_variables})

    def pull_from_downstream(
        self,
        global_variables: GlobalVariablesT,
        pull_methods: dict[
            str,
            PullMethod[BaseVariablesT, PulledVariablesT, MetadataT, GlobalVariablesT],
        ],
        agg_methods: dict[
            str,
            AggregationMethod[
                BaseVariablesT, PulledVariablesT, MetadataT, GlobalVariablesT
            ],
        ],
    ) -> "Graph[BaseVariablesT, PulledVariablesT, MetadataT, GlobalVariablesT]":
        """Pull data from downstream nodes for all root nodes in the graph.

        Starting from root nodes (nodes with no incoming edges), recursively processes
        all downstream dependencies, applying pull functions and aggregation functions to
        propagate data through the graph.

        Args:
            global_variables: Global variables accessible to all nodes and edges.
            pull_methods: Dictionary mapping method keys to pull method implementations.
            agg_methods: Dictionary mapping method keys to aggregation method implementations.

        Returns:
            A new Graph instance with updated nodes containing pulled variables from downstream.

        Raises:
            ValueError: If any function keys referenced in nodes/edges don't exist in the provided dictionaries.
        """
        # Validate that all function keys exist before processing
        self._validate_function_keys(pull_methods, agg_methods)

        pulled_from_downstream: dict[
            int, Node[BaseVariablesT, PulledVariablesT, MetadataT]
        ] = {}
        for node in self.root_nodes:
            self._pull_from_downstream_recursive(
                node_id=node.id,
                pulled=pulled_from_downstream,
                global_variables=global_variables,
                pull_methods=pull_methods,
                agg_methods=agg_methods,
            )

        return self.model_copy(update={"nodes": list(pulled_from_downstream.values())})
