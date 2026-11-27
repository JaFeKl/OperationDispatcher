"""Standalone dispatcher contract tests, without a Wheel.me adapter or fixture."""

from copy import deepcopy
from importlib.resources import files
import json

import pytest

pytest.importorskip("basyx.aas", reason="Install operation-dispatcher[aas] for AAS tests")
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
from operation_dispatcher_aas.submodel_templates.operations.V_0_1._model import reference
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
    assert not dispatcher.get_referable("PauseDispatcher").qualifier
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
        element for element in document["submodels"][0]["submodelElements"]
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
            assert not element.qualifier
            assert not element.input_variable
            assert not element.output_variable
    queue = restored.get_referable("Queue")
    assert queue.order_relevant
    assert len(queue.value) == 1
    for record in (queue.value[0], restored.get_referable("CurrentOperation")):
        assert {element.id_short for element in record.value} == {
            *OPERATION_FIELDS, "dependencies", "payload"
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

