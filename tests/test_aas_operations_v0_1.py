"""Standalone dispatcher contract tests, without a Wheel.me adapter or fixture."""

from copy import deepcopy
from importlib.resources import files
import json

import pytest

pytest.importorskip(
    "basyx.aas", reason="Install operation-dispatcher[aas] for AAS tests"
)
from basyx.aas import model
from basyx.aas.adapter.json import read_aas_json_file, write_aas_json_file

from operation_dispatcher_aas.submodel_templates.operations.V_0_1 import (
    SEMANTIC_ID,
    TEMPLATE_ID,
    DispatcherState,
    Operations,
    create_template,
    instantiate_v_0_1,
    write_template,
)
from operation_dispatcher_aas.submodel_templates.operations.V_0_1._model import (
    reference,
)
from operation_dispatcher_aas.submodel_templates.operations.V_0_1.operationrecords import (
    DEPENDENCY_FIELDS,
    OPERATION_FIELDS,
)


def machine_payload(data):
    return model.SubmodelElementCollection(
        "payload", [model.Property("task", str, data["task"])]
    )


def entry(identifier, *, current=False):
    return {
        "is_current_operation": current,
        "operation": {
            "id": identifier,
            "created_at": "2026-11-27T10:00:00.123456789Z",
            "state": "RUNNING" if current else "QUEUED",
            "dependencies": [],
            "payload": {"task": "inspect"},
        },
    }


def test_non_wheelme_payload_and_dispatch_order_roundtrip(tmp_path):
    schedule = [entry("z-next"), entry("active", current=True), entry("a-last")]
    original = deepcopy(schedule)
    submodel = model.Submodel(
        "urn:example:inspection-machine:operations",
        id_short="Operations",
        semantic_id=reference(SEMANTIC_ID),
        administration=model.AdministrativeInformation(version="7", revision="3"),
    )
    instantiate_v_0_1(
        submodel,
        Operations(
            payload_builder=machine_payload,
            state=DispatcherState(is_running=False, runtime_thread_alive=False),
            schedule=schedule,
        ),
    )
    path = tmp_path / "operations.json"
    write_aas_json_file(path, model.DictIdentifiableStore([submodel]))
    restored = next(iter(read_aas_json_file(path)))
    assert restored.id == submodel.id
    assert restored.administration.version == "7"
    assert restored.administration.revision == "3"
    assert restored.kind is model.ModellingKind.INSTANCE
    assert [
        item.get_referable("id").value for item in restored.get_referable("Queue").value
    ] == ["z-next", "a-last"]
    assert restored.get_referable("QueueSize").value == 2
    current = restored.get_referable("CurrentOperation")
    assert current.get_referable("id").value == "active"
    assert current.get_referable("payload").get_referable("task").value == "inspect"
    assert current.get_referable("created_at").value.endswith(".123456789Z")
    dispatcher = restored.get_referable("Dispatcher")
    assert dispatcher.get_referable("IsRunning").value is False
    assert dispatcher.get_referable("RuntimeThreadAlive").value is False
    assert dispatcher.get_referable("LastUpdated").value is None
    assert "invocationDelegation" not in {
        q.type for q in dispatcher.get_referable("PauseDispatcher").qualifier
    }
    assert schedule == original


@pytest.mark.parametrize("case", ["duplicate", "two_current", "queue_size"])
def test_dispatcher_rejects_inconsistent_schedule(case):
    schedule = [entry("first"), entry("second")]
    state = DispatcherState()
    if case == "duplicate":
        schedule[1]["operation"]["id"] = "first"
    elif case == "two_current":
        for item in schedule:
            item["is_current_operation"] = True
    else:
        state.queue_size = 5
    with pytest.raises(ValueError):
        Operations(machine_payload, state=state, schedule=schedule).elements()


def test_bundled_template_matches_generator_and_roundtrips(tmp_path):
    bundled = files("operation_dispatcher_aas").joinpath(
        "submodel_templates/operations/V_0_1/operations_submodel_template.json"
    )
    path = tmp_path / "operations_submodel_template.json"
    write_template(path)
    document = json.loads(path.read_text())
    assert document == json.loads(bundled.read_text())
    serialized_queue = next(
        element
        for element in document["submodels"][0]["submodelElements"]
        if element["idShort"] == "Queue"
    )
    assert "idShort" not in serialized_queue["value"][0]
    restored = next(iter(read_aas_json_file(path)))
    assert restored.kind is model.ModellingKind.TEMPLATE
    assert restored.administration.version == "0"
    assert restored.administration.revision == "1"
    assert restored.id == TEMPLATE_ID
    assert restored.administration.template_id == TEMPLATE_ID
    assert document["submodels"][0]["administration"]["templateId"] == TEMPLATE_ID
    assert restored.semantic_id.key[0].value == SEMANTIC_ID
    assert restored.get_referable("QueueSize").value is None
    dispatcher = restored.get_referable("Dispatcher")
    for element in dispatcher.value:
        if isinstance(element, model.Property):
            assert element.value is None
        else:
            assert isinstance(element, model.Operation)
            assert {q.type for q in element.qualifier} == {"HttpMethod", "ApiPath"}
            assert not element.input_variable
            assert {v.id_short for v in element.output_variable} == {
                "HttpStatusCode",
                "Response",
            }
    queue = restored.get_referable("Queue")
    assert queue.order_relevant
    assert len(queue.value) == 1
    for record in (queue.value[0], restored.get_referable("CurrentOperation")):
        assert {element.id_short for element in record.value} == {
            *OPERATION_FIELDS,
            "dependencies",
            "payload",
        }
        for name, (type_, _) in OPERATION_FIELDS.items():
            element = record.get_referable(name)
            assert element.value_type is type_
            assert element.value is None
        dependencies = record.get_referable("dependencies")
        assert not dependencies.order_relevant
        assert len(dependencies.value) == 1
        assert {element.id_short for element in dependencies.value[0].value} == set(
            DEPENDENCY_FIELDS
        )
        assert all(element.value is None for element in dependencies.value[0].value)
        assert not record.get_referable("payload").value


def test_template_can_be_instantiated_without_leaking_prototypes():
    template = create_template()
    template.id = "urn:example:inspection-machine:operations"
    instantiate_v_0_1(template, Operations(payload_builder=machine_payload))
    assert template.kind is model.ModellingKind.INSTANCE
    assert template.administration.template_id == TEMPLATE_ID
    assert template.get_referable("QueueSize").value == 0
    assert not template.get_referable("Queue").value
    assert not template.get_referable("CurrentOperation").value


def json_nodes(value):
    if isinstance(value, dict):
        yield value
        for child in value.values():
            yield from json_nodes(child)
    elif isinstance(value, list):
        for child in value:
            yield from json_nodes(child)


def bundled_document():
    return json.loads(
        files("operation_dispatcher_aas")
        .joinpath(
            "submodel_templates/operations/V_0_1/operations_submodel_template.json"
        )
        .read_text()
    )


def qualifiers(element):
    return {q["type"]: q["value"] for q in element.get("qualifiers", [])}


def action_input(action, name):
    return next(
        variable["value"]
        for variable in action["inputVariables"]
        if variable["value"]["idShort"] == name
    )


def fields(collection):
    return {element["idShort"]: element for element in collection["value"]}


def input_schema(element):
    return json.loads(qualifiers(element)["OpenApiSchema"])


def test_complete_action_contract_and_unbound_history_references():
    document = bundled_document()
    assert set(document) == {"submodels"}
    submodel = document["submodels"][0]
    top_level = {node["idShort"]: node for node in submodel["submodelElements"]}
    assert top_level.keys() == {
        "Dispatcher",
        "QueueSize",
        "Queue",
        "CurrentOperation",
        "OperationActions",
        "HistoryReferences",
    }
    operation_actions = top_level["OperationActions"]
    assert operation_actions["modelType"] == "SubmodelElementCollection"
    assert operation_actions["semanticId"]["keys"][0]["value"] == (
        "urn:sopl:operations:0:1:OperationActions"
    )
    assert {node["idShort"] for node in operation_actions["value"]} == {
        "AddOperations",
        "CancelOperation",
        "CompleteOperation",
        "PauseOperation",
        "ResumeOperation",
        "UpdateOperation",
    }
    assert all(node["modelType"] == "Operation" for node in operation_actions["value"])
    assert {
        node["idShort"]
        for node in top_level["Dispatcher"]["value"]
        if node["modelType"] == "Operation"
    } == {"PauseDispatcher", "ResumeDispatcher"}
    actions = {
        node["idShort"]: node
        for node in json_nodes(submodel)
        if node.get("modelType") == "Operation"
    }
    routes = {
        "PauseDispatcher": ("/dispatcher/pause", {"200", "409"}),
        "ResumeDispatcher": ("/dispatcher/resume", {"200", "409"}),
        "AddOperations": ("/operations/add", {"201", "400"}),
        "CancelOperation": (
            "/operations/{operation_id}/cancel",
            {"200", "400", "404", "409"},
        ),
        "CompleteOperation": (
            "/operations/{operation_id}/complete",
            {"200", "400", "404", "409"},
        ),
        "PauseOperation": (
            "/operations/{operation_id}/pause",
            {"200", "400", "404", "409"},
        ),
        "ResumeOperation": (
            "/operations/{operation_id}/resume",
            {"200", "400", "404", "409"},
        ),
        "UpdateOperation": (
            "/operations/{operation_id}/update",
            {"200", "400", "404", "409"},
        ),
    }
    assert actions.keys() == routes.keys()
    for name, (route, statuses) in routes.items():
        action = actions[name]
        assert qualifiers(action) == {"HttpMethod": "POST", "ApiPath": route}
        assert action["semanticId"]["keys"][0]["value"] == (
            f"urn:sopl:operations:0:1:api:{name}"
        )
        outputs = {v["value"]["idShort"]: v["value"] for v in action["outputVariables"]}
        assert outputs.keys() == {"HttpStatusCode", "Response"}
        assert outputs["HttpStatusCode"]["valueType"] == "xs:int"
        assert outputs["Response"]["modelType"] == "Blob"
        assert outputs["Response"]["contentType"] == "application/json"
        responses = json.loads(qualifiers(outputs["Response"])["OpenApiResponses"])
        assert responses.keys() == statuses
        for node in json_nodes(action):
            qs = qualifiers(node)
            if "InputRequired" in qs:
                assert qs["InputRequired"] in {"true", "false"}
                assert isinstance(json.loads(qs["OpenApiSchema"]), dict)
    history_references = top_level["HistoryReferences"]
    assert history_references["modelType"] == "SubmodelElementCollection"
    assert history_references["semanticId"]["keys"][0]["value"] == (
        "urn:sopl:operations:0:1:HistoryReferences"
    )
    references = {
        node["idShort"]: node
        for node in history_references["value"]
        if node["modelType"] == "ReferenceElement"
    }
    assert references.keys() == {"OperationHistory", "DispatchEventHistory"}
    assert all("value" not in reference for reference in references.values())
    for node in json_nodes(submodel):
        if node.get("modelType") in {"Property", "Blob"}:
            assert "value" not in node
        for key in node.get("semanticId", {}).get("keys", []):
            assert key["value"].startswith("urn:sopl:operations:0:1:")
    text = json.dumps(document).lower()
    for deployment_text in (
        "wheelme",
        "wheel.me",
        "node-red",
        "digilog",
        "my_goal_location",
    ):
        assert deployment_text not in text


def test_nested_input_constraints_and_response_schemas_are_preserved():
    actions = {
        node["idShort"]: node
        for node in json_nodes(bundled_document())
        if node.get("modelType") == "Operation"
    }
    add_body = action_input(actions["AddOperations"], "body")
    assert qualifiers(add_body)["InputRequired"] == "true"
    assert add_body["orderRelevant"] is True
    add_schema = input_schema(add_body)["items"]
    assert add_schema["required"] == ["payload"]
    assert set(add_schema["properties"]) == {
        "dependencies",
        "due_date",
        "job_id",
        "payload",
        "planned_duration",
        "priority",
        "release_date",
    }
    assert add_schema["properties"]["payload"] == {
        "type": "object",
        "additionalProperties": True,
    }
    dependency = add_schema["properties"]["dependencies"]["items"]
    assert set(dependency["required"]) == {"depends_on_operation_id", "dependency_type"}
    assert dependency["properties"]["depends_on_operation_id"]["format"] == "uuid"
    assert dependency["properties"]["dependency_type"]["enum"] == [
        "FINISH_TO_START",
        "START_TO_START",
    ]
    item = fields(add_body["value"][0])
    assert item["payload"]["modelType"] == "Blob"
    assert item["payload"]["contentType"] == "application/json"
    for name in (
        "CancelOperation",
        "CompleteOperation",
        "PauseOperation",
        "ResumeOperation",
        "UpdateOperation",
    ):
        identifier = action_input(actions[name], "operation_id")
        assert qualifiers(identifier)["InputRequired"] == "true"
        assert input_schema(identifier) == {"type": "string", "format": "uuid"}
        body = action_input(actions[name], "body")
        assert qualifiers(body)["InputRequired"] == (
            "true" if name in {"CompleteOperation", "UpdateOperation"} else "false"
        )
    complete = input_schema(action_input(actions["CompleteOperation"], "body"))
    assert complete["required"] == ["outcome"]
    assert complete["properties"]["outcome"]["enum"] == ["SUCCESS", "FAILURE"]
    assert complete["properties"]["meta_data"]["default"] == {}
    update = input_schema(action_input(actions["UpdateOperation"], "body"))
    assert set(update["properties"]) == {
        "dependencies",
        "due_date",
        "payload",
        "planned_duration",
        "priority",
        "release_date",
    }
    for name in ("due_date", "release_date", "planned_duration"):
        assert update["properties"][name]["x-nullable"] is True
    assert update["properties"]["planned_duration"]["format"] == "int64"
    response = next(
        v["value"]
        for v in actions["UpdateOperation"]["outputVariables"]
        if v["value"]["idShort"] == "Response"
    )
    responses = json.loads(qualifiers(response)["OpenApiResponses"])
    assert set(responses["200"]["required"]) == {"operation", "is_current_operation"}
    operation = responses["200"]["properties"]["operation"]
    assert operation["properties"]["start_time"]["oneOf"] == [
        {"format": "date-time", "type": "string"},
        {"type": "null"},
    ]
    for status in ("400", "404", "409"):
        assert set(responses[status]["required"]) == {"error", "message", "code"}


def test_instance_binds_actions_and_histories_without_mutating_template(tmp_path):
    operation_endpoints = {
        name: f"https://example.com/delegate/operations/{suffix}"
        for name, suffix in (
            ("AddOperations", "add"),
            ("CancelOperation", "cancel"),
            ("CompleteOperation", "complete"),
            ("PauseOperation", "pause"),
            ("ResumeOperation", "resume"),
            ("UpdateOperation", "update"),
        )
    }
    expected_endpoints = {
        **operation_endpoints,
        "PauseDispatcher": "https://example.com/delegate/dispatcher/pause",
        "ResumeDispatcher": "https://example.com/delegate/dispatcher/resume",
    }
    history = model.ModelReference(
        (model.Key(model.KeyTypes.SUBMODEL, "urn:example:operation-history"),),
        model.Submodel,
    )
    events = model.ModelReference(
        (model.Key(model.KeyTypes.SUBMODEL, "urn:example:event-history"),),
        model.Submodel,
    )
    submodel = create_template()
    submodel.id = "urn:example:machine:operations"
    instantiate_v_0_1(
        submodel,
        Operations(
            payload_builder=machine_payload,
            pause_dispatcher_endpoint=expected_endpoints["PauseDispatcher"],
            resume_dispatcher_endpoint=expected_endpoints["ResumeDispatcher"],
            operation_endpoints=operation_endpoints,
            operation_history_reference=history,
            dispatch_event_history_reference=events,
        ),
    )
    path = tmp_path / "bound-instance.json"
    write_aas_json_file(path, model.DictIdentifiableStore([submodel]))
    restored = next(iter(read_aas_json_file(path)))
    document = json.loads(path.read_text())
    serialized_actions = {
        node["idShort"]: node
        for node in json_nodes(document)
        if node.get("modelType") == "Operation"
    }
    assert serialized_actions.keys() == expected_endpoints.keys()
    for name, endpoint in expected_endpoints.items():
        parent = (
            restored.get_referable("OperationActions")
            if name in operation_endpoints
            else restored.get_referable("Dispatcher")
        )
        action = parent.get_referable(name)
        qs = {q.type: q.value for q in action.qualifier}
        assert qs["invocationDelegation"] == endpoint
        assert qs["HttpMethod"] == "POST"
        assert len(action.output_variable) == 2
        # BaSyx v1.1.5 resolves this exact qualifier on the Operation itself.
        delegation = [
            q
            for q in serialized_actions[name]["qualifiers"]
            if q["type"] == "invocationDelegation"
        ]
        assert len(delegation) == 1
        assert delegation[0]["valueType"] == "xs:string"
        assert delegation[0]["value"] == endpoint
    for node in json_nodes(document):
        if node.get("modelType") in {"Submodel", "SubmodelElementCollection"}:
            assert "invocationDelegation" not in qualifiers(node)
    restored_references = restored.get_referable("HistoryReferences")
    assert restored_references.get_referable("OperationHistory").value == history
    assert restored_references.get_referable("DispatchEventHistory").value == events
    fresh = create_template()
    assert (
        fresh.get_referable("HistoryReferences").get_referable("OperationHistory").value
        is None
    )
    for name in expected_endpoints:
        parent = fresh.get_referable(
            "OperationActions" if name in operation_endpoints else "Dispatcher"
        )
        assert "invocationDelegation" not in {
            q.type for q in parent.get_referable(name).qualifier
        }


@pytest.mark.parametrize(
    "endpoint",
    [
        "ftp://example.com/add",
        "https://user:secret@example.com/add",
        "https://example.com/add?token=secret",
        "https://example.com/add#fragment",
    ],
)
def test_operation_delegation_rejects_invalid_endpoints(endpoint):
    with pytest.raises(ValueError, match="endpoint"):
        Operations(
            payload_builder=machine_payload,
            operation_endpoints={"AddOperations": endpoint},
        ).elements()


def test_unknown_action_endpoint_is_rejected():
    with pytest.raises(ValueError, match="Unsupported operation actions"):
        Operations(
            payload_builder=machine_payload,
            operation_endpoints={"AddOperation": "https://example.com/add"},
        ).elements()
