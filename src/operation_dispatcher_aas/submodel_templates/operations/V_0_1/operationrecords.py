"""Native dispatcher API records with an asset-supplied payload builder."""

import math
from collections.abc import Callable

from basyx.aas import model

from ._model import reference, utc_text

BASE = "urn:sopl:operations:0:1"
PayloadBuilder = Callable[[dict], model.SubmodelElementCollection]

# A missing/JSON-null optional value remains an empty typed property.
OPERATION_FIELDS = {
    "created_at": (str, "UTC operation creation timestamp."),
    "due_date": (str, "UTC operation due date, when supplied."),
    "id": (str, "Operation identifier supplied by the dispatcher."),
    "job_id": (
        str,
        "Optional business-level operation association supplied by the API; Jobs owns current-job context.",
    ),
    "start_time": (str, "UTC operation start time, when supplied."),
    "finish_time": (str, "UTC operation finish time, when supplied."),
    "outcome": (str, "Operation outcome reported by the dispatcher."),
    "planned_duration": (
        model.datatypes.Long,
        "Planned operation duration in milliseconds.",
    ),
    "priority": (
        model.datatypes.Long,
        "Numeric operation priority; queue order is supplied separately.",
    ),
    "release_date": (str, "UTC operation release date, when supplied."),
    "resource_id": (str, "Resource identifier associated with this operation."),
    "retry_count": (model.datatypes.Long, "Number of operation retries."),
    "state": (str, "Operation state reported by the dispatcher."),
    "termination_reason": (str, "Reported reason for operation termination."),
}
DEPENDENCY_FIELDS = {
    "created_at": (str, "UTC dependency creation timestamp."),
    "dependency_type": (
        str,
        "Dependency relationship type, for example FINISH_TO_START.",
    ),
    "depends_on_operation_id": (
        str,
        "Identifier of the operation this dependency refers to.",
    ),
    "id": (str, "Dependency identifier."),
}


def properties(data: dict, fields: dict, context: str) -> list[model.Property]:
    result = []
    for name, (type_, description) in fields.items():
        value = data.get(name)
        if value is not None:
            if type_ is str and not isinstance(value, str):
                raise ValueError(f"{context}.{name} must be text or null")
            if type_ is model.datatypes.Long and type(value) is not int:
                raise ValueError(f"{context}.{name} must be an integer or null")
            if type_ is float and (
                type(value) not in {int, float} or not math.isfinite(value)
            ):
                raise ValueError(f"{context}.{name} must be a finite number or null")
            if type_ is float:
                value = float(value)
            if name in {
                "created_at",
                "due_date",
                "release_date",
                "start_time",
                "finish_time",
            }:
                utc_text(value)
        result.append(
            model.Property(
                name,
                type_,
                value,
                semantic_id=reference(f"{BASE}:{context}:{name}"),
                description={"en": description},
            )
        )
    return result


def operation_entry(
    data: dict, payload_builder: PayloadBuilder
) -> model.SubmodelElementCollection:
    """Build operation fields directly; the source wrapper is used only for membership."""
    if not isinstance(data, dict) or set(data) != {"is_current_operation", "operation"}:
        raise ValueError("Schedule entries require is_current_operation and operation")
    current = data["is_current_operation"]
    operation = data["operation"]
    if type(current) is not bool or not isinstance(operation, dict):
        raise ValueError(
            "Schedule entry requires a boolean flag and an operation object"
        )
    unknown = set(operation) - {*OPERATION_FIELDS, "dependencies", "payload"}
    if unknown:
        raise ValueError(f"Unsupported operation fields: {sorted(unknown)}")
    for name in ("id", "created_at", "state"):
        if not isinstance(operation.get(name), str) or not operation[name].strip():
            raise ValueError(f"Operation {name} is required")
    dependencies = operation.get("dependencies")
    payload = operation.get("payload")
    if not isinstance(dependencies, list) or not isinstance(payload, dict):
        raise ValueError(  # noqa: TRY004 - invalid API data uses ValueError throughout
            "Operation dependencies must be a list and payload must be an object"
        )
    dependency_elements = []
    for dependency in dependencies:
        if not isinstance(dependency, dict) or set(dependency) != set(
            DEPENDENCY_FIELDS
        ):
            raise ValueError(
                "Dependency must contain created_at, dependency_type, depends_on_operation_id and id"
            )
        if any(
            not isinstance(value, str) or not value.strip()
            for value in dependency.values()
        ):
            raise ValueError("Dependency fields must be nonempty strings")
        dependency_elements.append(
            model.SubmodelElementCollection(
                None,
                properties(dependency, DEPENDENCY_FIELDS, "dependency"),
                semantic_id=reference(f"{BASE}:dependency"),
                description={"en": "One operation dependency from the dispatcher API."},
            )
        )
    payload_element = payload_builder(payload)
    if (
        not isinstance(payload_element, model.SubmodelElementCollection)
        or payload_element.id_short != "payload"
    ):
        raise ValueError("Payload builder must return a collection named payload")
    return _operation_collection(operation, dependency_elements, payload_element)


def operation_template() -> model.SubmodelElementCollection:
    """Declare all record fields with empty values and one dependency prototype."""
    dependency = model.SubmodelElementCollection(
        None,
        properties({}, DEPENDENCY_FIELDS, "dependency"),
        semantic_id=reference(f"{BASE}:dependency"),
        description={"en": "Dependency prototype; replace with actual dependencies."},
    )
    return _operation_collection(
        {},
        [dependency],
        model.SubmodelElementCollection(
            "payload",
            [],
            description={"en": "Extend this collection with application-specific payload fields."},
        ),
    )


def _operation_collection(
    operation: dict,
    dependency_elements: list[model.SubmodelElementCollection],
    payload_element: model.SubmodelElementCollection,
) -> model.SubmodelElementCollection:
    return model.SubmodelElementCollection(
        None,
        [
            *properties(operation, OPERATION_FIELDS, "operation"),
            model.SubmodelElementList(
                "dependencies",
                model.SubmodelElementCollection,
                dependency_elements,
                order_relevant=False,
                semantic_id=reference(f"{BASE}:dependencies"),
                semantic_id_list_element=reference(f"{BASE}:dependency"),
                description={
                    "en": "Dependency objects; list position does not determine execution order."
                },
            ),
            payload_element,
        ],
        semantic_id=reference(f"{BASE}:operation"),
        description={
            "en": "Native dispatcher operation, including asset-specific payload."
        },
    )
