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


class PulledVariables(TypedDict):
    pulled_var0: int | None
    pulled_var1: int | None


class Metadata(TypedDict):
    metadata_var0: str


class GlobalVariables(TypedDict):
    global_var0: int


class SpyAggMethods(BaseModel):

    _call_logs: list[tuple[str, dict[str, Any]]] = PrivateAttr(default_factory=list)

    def pass_through(
        self,
        base_variables: BaseVariables,
        pulled_variables: PulledVariables,
        metadata: Metadata,
        global_variables: GlobalVariables,
        pulled_variables_collection: list[PulledVariables],
        config: Any,
    ) -> PulledVariables:

        self._call_logs.append(
            (
                "sum_var0",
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
        return pulled_variables

    def as_dict(
        self,
    ) -> dict[
        str,
        AggregationMethod[BaseVariables, PulledVariables, Metadata, GlobalVariables],
    ]:
        return {"pass_through": self.pass_through}


class SpyPullMethods(BaseModel):

    _call_logs: list[tuple[str, dict[str, Any]]] = PrivateAttr(default_factory=list)

    def get(
        self,
        pulled_variables: PulledVariables,
        metadata: Metadata,
        global_variables: GlobalVariables,
        sharing_node_count: int,
        config: Any,
    ) -> PulledVariables:
        self._call_logs.append(
            (
                "get",
                {
                    "pulled_variables": pulled_variables,
                    "metadata": metadata,
                    "global_variables": global_variables,
                    "sharing_node_count": sharing_node_count,
                    "config": config,
                },
            )
        )
        return pulled_variables

    def as_dict(
        self,
    ) -> dict[str, PullMethod[PulledVariables, Metadata, GlobalVariables]]:
        return {"get": self.get}


class SpyNode(Node[BaseVariables, PulledVariables, Metadata, GlobalVariables]):
    _call_log: list[tuple[str, dict[str, Any]]] = PrivateAttr(default_factory=list)
