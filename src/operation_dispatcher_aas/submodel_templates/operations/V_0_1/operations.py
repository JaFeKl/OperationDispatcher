"""SOPL Operations blueprint 0.1, with nested dispatcher status.

LastUpdated is the latest
registered dispatch event's UTC timestamp, not a heartbeat or build timestamp.
Unknown values remain empty properties. This module performs no runtime IO.
"""

from __future__ import annotations

import math
from copy import deepcopy
from dataclasses import dataclass, field

from basyx.aas import model

from ._model import reference, utc_text
from .actions import OPERATION_ACTION_NAMES, operation_action
from .operationrecords import PayloadBuilder, operation_entry

BASE = "urn:sopl:operations:0:1"
SEMANTIC_ID = f"{BASE}:Operations"
TEMPLATE_ID = (
    "https://raw.githubusercontent.com/JaFeKl/OperationDispatcher/operations-v0.1.0/"
    "src/operation_dispatcher_aas/submodel_templates/operations/V_0_1/"
    "operations_submodel_template.json"
)


def _property(name: str, type_: type, value: object, description: str):
    return model.Property(
        name,
        type_,
        value,
        semantic_id=reference(f"{BASE}:{name}"),
        description={"en": description},
    )


def _collection(name: str, elements: list, description: str):
    return model.SubmodelElementCollection(
        name,
        elements,
        semantic_id=reference(f"{BASE}:{name}"),
        description={"en": description},
    )


@dataclass
class DispatcherState:
    """Dispatcher runtime fields; None denotes an unavailable value."""

    is_running: bool | None = None
    is_paused: bool | None = None
    queue_size: int | None = None
    running_since: str | None = None
    last_updated: str | None = None
    runtime_last_error: str | None = None
    runtime_thread_alive: bool | None = None
    uptime_seconds: float | None = None

    def validate(self) -> None:
        for value in (self.is_running, self.is_paused, self.runtime_thread_alive):
            if value is not None and type(value) is not bool:
                raise ValueError("Runtime flags must be bool or None")
        if self.queue_size is not None and (
            type(self.queue_size) is not int or self.queue_size < 0
        ):
            raise ValueError("Queue size must be a nonnegative integer or None")
        if self.last_updated is not None:
            utc_text(self.last_updated)
        if self.running_since is not None:
            utc_text(self.running_since)
        if self.runtime_last_error is not None and not isinstance(
            self.runtime_last_error, str
        ):
            raise ValueError("Runtime last error must be text or None")
        if self.uptime_seconds is not None and (
            type(self.uptime_seconds) not in {int, float}
            or not math.isfinite(self.uptime_seconds)
            or self.uptime_seconds < 0
        ):
            raise ValueError("Uptime must be finite and nonnegative")


@dataclass
class Operations:
    payload_builder: PayloadBuilder
    state: DispatcherState = field(default_factory=DispatcherState)
    schedule: list[dict] = field(default_factory=list)
    extra_elements: list[model.SubmodelElement] = field(default_factory=list)
    pause_dispatcher_endpoint: str | None = None
    resume_dispatcher_endpoint: str | None = None
    operation_endpoints: dict[str, str] = field(default_factory=dict)
    operation_history_reference: model.ModelReference | None = None
    dispatch_event_history_reference: model.ModelReference | None = None

    @property
    def queued_operations(self) -> list[dict]:
        return [entry for entry in self.schedule if not entry["is_current_operation"]]

    @property
    def active_operations(self) -> list[dict]:
        return [entry for entry in self.schedule if entry["is_current_operation"]]

    def validate(self) -> None:
        self.state.validate()
        unknown_actions = self.operation_endpoints.keys() - set(OPERATION_ACTION_NAMES)
        if unknown_actions:
            raise ValueError(f"Unsupported operation actions: {sorted(unknown_actions)}")
        for entry in self.schedule:
            operation_entry(entry, self.payload_builder)
        if len(self.active_operations) > 1:
            raise ValueError("A dispatcher has at most one active operation")
        if self.state.queue_size is not None and self.state.queue_size != len(
            self.queued_operations
        ):
            raise ValueError("Queue size must match the supplied ordered schedule")
        ids = [entry["operation"]["id"] for entry in self.schedule]
        if len(ids) != len(set(ids)):
            raise ValueError("Operations need unique identifiers across the schedule")

    def elements(self) -> list[model.SubmodelElement]:
        self.validate()
        queue_size = len(self.queued_operations)
        queue_entries = [
            operation_entry(entry, self.payload_builder)
            for entry in self.queued_operations
        ]
        values = [
            _collection(
                "Dispatcher",
                [
                    _property(
                        "IsRunning",
                        bool,
                        self.state.is_running,
                        "Whether the dispatcher runtime loop is running; independent of operation state.",
                    ),
                    _property(
                        "IsPaused",
                        bool,
                        self.state.is_paused,
                        "Whether dispatcher runtime dispatching is paused; independent of operation pause.",
                    ),
                    _property(
                        "LastUpdated",
                        str,
                        self.state.last_updated,
                        "UTC timestamp of the latest registered dispatch event. This is event time, not AAS generation time or proof that runtime flags were observed at that instant. Unknown if no event is available.",
                    ),
                    _property(
                        "RunningSince",
                        str,
                        self.state.running_since,
                        "UTC start of the dispatcher runtime, when reported by the dispatcher.",
                    ),
                    _property(
                        "RuntimeLastError",
                        str,
                        self.state.runtime_last_error,
                        "Last runtime error text reported by the dispatcher. An empty value represents a null or unavailable source value; it does not alone establish runtime health.",
                    ),
                    _property(
                        "RuntimeThreadAlive",
                        bool,
                        self.state.runtime_thread_alive,
                        "Whether the dispatcher runtime thread is alive, as reported by the dispatcher; independent of IsRunning and IsPaused.",
                    ),
                    _property(
                        "UptimeSeconds",
                        float,
                        self.state.uptime_seconds,
                        "Dispatcher-reported runtime uptime in seconds. Not inferred from dispatch event times or robot uptime.",
                    ),
                    operation_action(
                        "PauseDispatcher", self.pause_dispatcher_endpoint
                    ),
                    operation_action(
                        "ResumeDispatcher", self.resume_dispatcher_endpoint
                    ),
                ],
                "Dispatcher runtime status and latest registered dispatch event timestamp.",
            ),
            _property(
                "QueueSize",
                model.datatypes.Long,
                queue_size,
                "Number of operations in the dispatch queue.",
            ),
            model.SubmodelElementList(
                "Queue",
                model.SubmodelElementCollection,
                queue_entries,
                order_relevant=True,
                semantic_id=reference(f"{BASE}:Queue"),
                semantic_id_list_element=reference(f"{BASE}:operation"),
                description={
                    "en": "Queued operations in dispatcher schedule order. Index 0 is next scheduled for dispatch; the final index is last. Active operations are excluded. Preserve the supplied order; do not sort by identifier, priority or creation time."
                },
            ),
        ]
        if self.active_operations:
            current_operation = operation_entry(
                self.active_operations[0], self.payload_builder
            )
            current_operation.id_short = "CurrentOperation"
        else:
            current_operation = model.SubmodelElementCollection(
                "CurrentOperation",
                [],
                semantic_id=reference(f"{BASE}:operation"),
                description={
                    "en": "Current operation; empty when no operation is current."
                },
            )
        values.append(current_operation)
        values.append(
            _collection(
                "OperationActions",
                [
                    operation_action(name, self.operation_endpoints.get(name))
                    for name in OPERATION_ACTION_NAMES
                ],
                "Actions for adding, cancelling, completing, pausing, resuming and updating operations.",
            )
        )
        history_references = []
        for name, target in (
            ("OperationHistory", self.operation_history_reference),
            ("DispatchEventHistory", self.dispatch_event_history_reference),
        ):
            history_references.append(
                model.ReferenceElement(
                    name,
                    deepcopy(target),
                    semantic_id=reference(f"{BASE}:{name}"),
                    description={
                        "en": f"Reference to the separate {name} Time Series submodel."
                    },
                )
            )
        values.append(
            _collection(
                "HistoryReferences",
                history_references,
                "References to the separate operation and dispatch-event history submodels.",
            )
        )
        values.extend(deepcopy(self.extra_elements))
        if len({e.id_short for e in values}) != len(values):
            raise ValueError("Duplicate dispatcher element idShort")
        return values


def instantiate_v_0_1(submodel: model.Submodel, data: Operations) -> model.Submodel:
    """Populate the blueprint, declaring controls without invoking them."""
    if (
        submodel.semantic_id is None
        or len(submodel.semantic_id.key) != 1
        or submodel.semantic_id.key[0].value != SEMANTIC_ID
    ):
        raise ValueError(f"Expected dispatcher semantic identifier {SEMANTIC_ID}")
    elements = data.elements()
    submodel.submodel_element.clear()
    for element in elements:
        submodel.submodel_element.add(element)
    submodel.kind = model.ModellingKind.INSTANCE
    return submodel
