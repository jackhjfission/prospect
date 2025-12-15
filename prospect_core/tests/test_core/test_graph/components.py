from typing import Any, TypedDict

from pydantic import BaseModel, PrivateAttr

from prospect_core.core.graph import (
    AggregationMethod,
    Node,
    PullMethod,
)


class BaseVariables(TypedDict):
    base_var0: int
    base_var1: int


class Metadata(TypedDict):
    node_id: int


class GlobalVariables(TypedDict):
    global_var0: int


class PathObj(BaseModel):
    node_id: int
    base_var0: int
    global_var0: int
    sharing_node_count: int
    config_var0: str


class PulledVariables(TypedDict):
    path_from_upstream: list[list[PathObj]]
    path_from_downstream: list[list[PathObj]]


class GenericConfig(BaseModel):
    config_var0: str


class SpyAggMethods(BaseModel):

    _call_logs: list[tuple[str, dict[str, Any]]] = PrivateAttr(default_factory=list)

    def collect_upstream_path(
        self,
        base_variables: BaseVariables,
        pulled_variables: PulledVariables,
        metadata: Metadata,
        global_variables: GlobalVariables,
        pulled_variables_collection: list[PulledVariables],
        config: GenericConfig,
    ) -> PulledVariables:
        """Collect all possible paths to this node from its dependencies."""

        self._call_logs.append(
            (
                "collect_upstream_path",
                {
                    "base_variables": base_variables,
                    "pulled_variables": pulled_variables,
                    "metadata": metadata,
                    "global_variables": global_variables,
                    "pulled_variables_collection": pulled_variables_collection,
                    "config": config,
                },
            )
        )
        paths: list[list[PathObj]] = []
        for pv in pulled_variables_collection:
            for p in pv["path_from_upstream"]:
                paths.append(p)
        pulled_variables["path_from_upstream"] = paths
        return pulled_variables

    def collect_downstream_path(
        self,
        base_variables: BaseVariables,
        pulled_variables: PulledVariables,
        metadata: Metadata,
        global_variables: GlobalVariables,
        pulled_variables_collection: list[PulledVariables],
        config: GenericConfig,
    ) -> PulledVariables:
        """Collect all possible paths to this node from its dependencies."""

        self._call_logs.append(
            (
                "collect_upstream_path",
                {
                    "base_variables": base_variables,
                    "pulled_variables": pulled_variables,
                    "metadata": metadata,
                    "global_variables": global_variables,
                    "pulled_variables_collection": pulled_variables_collection,
                    "config": config,
                },
            )
        )
        paths: list[list[PathObj]] = []
        for pv in pulled_variables_collection:
            for p in pv["path_from_downstream"]:
                paths.append(p)
        pulled_variables["path_from_downstream"] = paths
        return pulled_variables

    def as_dict(
        self,
    ) -> dict[
        str,
        AggregationMethod[BaseVariables, PulledVariables, Metadata, GlobalVariables],
    ]:
        return {
            "collect_upstream_path": self.collect_upstream_path,
            "collect_downstream_path": self.collect_downstream_path,
        }


class SpyPullMethods(BaseModel):

    _call_logs: list[tuple[str, dict[str, Any]]] = PrivateAttr(default_factory=list)

    def collect_upstream_path(
        self,
        base_variables: BaseVariables,
        pulled_variables: PulledVariables,
        metadata: Metadata,
        global_variables: GlobalVariables,
        sharing_node_count: int,
        config: GenericConfig,
    ) -> PulledVariables:
        """Pull the possible paths to this node from its dependencies."""

        self._call_logs.append(
            (
                "collect_path",
                {
                    "base_variables": base_variables,
                    "pulled_variables": pulled_variables,
                    "metadata": metadata,
                    "global_variables": global_variables,
                    "sharing_node_count": sharing_node_count,
                    "config": config,
                },
            )
        )

        if pulled_variables["path_from_upstream"]:
            for p in pulled_variables["path_from_upstream"]:
                p.append(
                    PathObj(
                        base_var0=base_variables["base_var0"],
                        node_id=metadata["node_id"],
                        global_var0=global_variables["global_var0"],
                        sharing_node_count=sharing_node_count,
                        config_var0=config.config_var0,
                    )
                )
        else:
            pulled_variables["path_from_upstream"] = [
                [
                    PathObj(
                        base_var0=base_variables["base_var0"],
                        node_id=metadata["node_id"],
                        global_var0=global_variables["global_var0"],
                        sharing_node_count=sharing_node_count,
                        config_var0=config.config_var0,
                    )
                ]
            ]

        return pulled_variables

    def collect_downstream_path(
        self,
        base_variables: BaseVariables,
        pulled_variables: PulledVariables,
        metadata: Metadata,
        global_variables: GlobalVariables,
        sharing_node_count: int,
        config: GenericConfig,
    ) -> PulledVariables:
        """Pull the possible paths to this node from its dependencies."""

        self._call_logs.append(
            (
                "collect_path",
                {
                    "base_variables": base_variables,
                    "pulled_variables": pulled_variables,
                    "metadata": metadata,
                    "global_variables": global_variables,
                    "sharing_node_count": sharing_node_count,
                    "config": config,
                },
            )
        )

        if pulled_variables["path_from_downstream"]:
            for p in pulled_variables["path_from_downstream"]:
                p.append(
                    PathObj(
                        base_var0=base_variables["base_var0"],
                        node_id=metadata["node_id"],
                        global_var0=global_variables["global_var0"],
                        sharing_node_count=sharing_node_count,
                        config_var0=config.config_var0,
                    )
                )
        else:
            pulled_variables["path_from_downstream"] = [
                [
                    PathObj(
                        base_var0=base_variables["base_var0"],
                        node_id=metadata["node_id"],
                        global_var0=global_variables["global_var0"],
                        sharing_node_count=sharing_node_count,
                        config_var0=config.config_var0,
                    )
                ]
            ]

        return pulled_variables

    def as_dict(
        self,
    ) -> dict[
        str, PullMethod[BaseVariables, PulledVariables, Metadata, GlobalVariables]
    ]:
        return {
            "collect_upstream_path": self.collect_upstream_path,
            "collect_downstream_path": self.collect_downstream_path,
        }


class SpyNode(Node[BaseVariables, PulledVariables, Metadata]):
    _call_log: list[tuple[str, dict[str, Any]]] = PrivateAttr(default_factory=list)
