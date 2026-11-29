# Operations submodel template

The initial contract is **V_0_1 (0.1.0, unreleased draft)**, with semantic ID
`urn:sopl:operations:0:1:Operations`. Its version is independent of the dispatcher
package and of consuming assets. Future contract versions live beside
[V_0_1](V_0_1/) under this directory.

The Operations contract belongs to the Operation Dispatcher. It contains no
Wheel.me imports, asset identifiers, payload fields or deployment URLs.
This is a custom SOPL blueprint, not an IDTA standard.

## Files

The [V_0_1](V_0_1/) folder contains:

- `operations.py`: DispatcherState, Operations and `instantiate_v_0_1`.
- `operationrecords.py`: native operation/dependency fields and payload callback.
- `actions.py` and `action_signatures.json`: complete versioned action declarations,
  input constraints and response schemas, with optional instance delegation URLs.
- `template.py`: complete template construction and AAS JSON serialization.
- `operations_submodel_template.json`: generated artifact for reuse without Python.
- `__main__.py`: regeneration command.
- `__init__.py`: public model exports and the development version.

## Contract

```text
Operations                           semantic ID urn:sopl:operations:0:1:Operations
  Dispatcher                         collection
    IsRunning, IsPaused              boolean
    LastUpdated, RunningSince        UTC timestamp string
    RuntimeLastError                 string
    RuntimeThreadAlive               boolean
    UptimeSeconds                    double, seconds
    PauseDispatcher, ResumeDispatcher
  QueueSize                          integer
  Queue                              ordered list of operation collections
  CurrentOperation                   operation collection; empty when absent
  OperationActions                   collection
    AddOperations, CancelOperation, CompleteOperation
    PauseOperation, ResumeOperation, UpdateOperation
  HistoryReferences                  collection
    OperationHistory                 reference; unset until bound by application
    DispatchEventHistory             reference; unset until bound by application
  <optional application-supplied elements>
```

OperationActions groups the six actions that manage individual operations.
Dispatcher pause/resume remain inside Dispatcher. HistoryReferences groups the
two links to separate history submodels. Clients address these members through
their collection paths, for example `OperationActions.AddOperations` and
`HistoryReferences.OperationHistory`. Member semantic IDs and invocation schemas
are preserved; the collections have semantic IDs ending in `:OperationActions`
and `:HistoryReferences` in the same contract namespace.

All eight actions, including PauseDispatcher and ResumeDispatcher, declare
`HttpMethod=POST`, `ApiPath`, and output variables `HttpStatusCode` (integer) and
`Response` (application/json Blob). `OpenApiResponses` preserves success and error
response schemas. Action semantic IDs use `urn:sopl:operations:0:1:api:<name>`.
Input variables retain `InputRequired` and `OpenApiSchema` qualifiers, including
nested dependency schemas, UUID and date-time formats, enums, defaults and
nullability. These qualifiers describe the contract; the invocation adapter must
validate it. JSON Blob inputs contain UTF-8 JSON bytes (base64 in AAS JSON).
HTTP errors are not successes: callers inspect HttpStatusCode and Response;
adapter failures use the AAS invocation result.

AddOperations accepts a required list of requests with required payload and
optional scheduling fields, job association and dependency descriptors.
CancelOperation, CompleteOperation, PauseOperation, ResumeOperation and
UpdateOperation require operation_id. CompleteOperation requires an outcome of
SUCCESS or FAILURE and application approval; UpdateOperation accepts only the
declared payload and scheduling fields. Their bodies preserve the complete
request schemas in the JSON artifact. Dispatcher pause/resume have no inputs;
they retain their HTTP response signatures.

Queue index 0 is next to dispatch. The producer supplies schedule order; the
builder preserves it and excludes the current operation. At most one operation
may be current, and identifiers must be unique across the entire schedule.
CurrentOperation has the same fields and semantics as a Queue entry.

Each input entry is `{is_current_operation, operation}`. The boolean selects
membership; neither it nor the outer `operation` wrapper is exported. Operation
fields are `created_at`, `due_date`, `id`, `job_id`, `start_time`, `finish_time`,
`outcome`, `planned_duration`, `priority`, `release_date`, `resource_id`,
`retry_count`, `state`, `termination_reason`, `dependencies` and `payload`.
`planned_duration` is integer milliseconds; priority and retry_count are integers.
Missing or null optional fields remain empty typed properties.

Dependencies form a list of collections containing `created_at`, `dependency_type`,
`depends_on_operation_id` and `id`. Dependency list position does not set execution
order. List entries have no serialized idShort; identify operations by their `id`.
The caller's payload builder must return a collection named `payload`.

LastUpdated is the latest registered dispatch event's UTC timestamp. It is not
generation time, a heartbeat or proof that runtime flags were observed then.
The caller selects the event and enforces any snapshot cutoff. Unknown runtime
values remain empty. UptimeSeconds is reported uptime, not a calculation from
event time. RuntimeThreadAlive is independent of IsRunning. PauseDispatcher and
ResumeDispatcher control dispatching, not an active operation or asset motion.

## Use with any asset

```python
from basyx.aas import model
from operation_dispatcher_aas.submodel_templates.operations.V_0_1 import (
    SEMANTIC_ID,
    TEMPLATE_ID,
    DispatcherState,
    Operations,
    instantiate_v_0_1,
)


def reference(identifier):
    return model.ExternalReference(
        (model.Key(model.KeyTypes.GLOBAL_REFERENCE, identifier),)
    )


def payload(data):
    return model.SubmodelElementCollection(
        "payload",
        [
            model.Property("task", str, data["task"]),
        ],
    )


submodel = model.Submodel(
    "urn:example:machine:operations",
    id_short="Operations",
    semantic_id=reference(SEMANTIC_ID),
    administration=model.AdministrativeInformation(template_id=TEMPLATE_ID),
)
instantiate_v_0_1(
    submodel,
    Operations(
        payload_builder=payload,
        state=DispatcherState(is_running=True),
        schedule=[
            {
                "is_current_operation": False,
                "operation": {
                    "id": "task-1",
                    "created_at": "2026-11-27T10:00:00Z",
                    "state": "QUEUED",
                    "dependencies": [],
                    "payload": {"task": "inspect"},
                },
            }
        ],
    ),
)
```

The instantiator retains caller-supplied identity and administrative metadata.
It replaces elements and sets the kind to Instance. It performs no runtime I/O.

Applications can bind `pause_dispatcher_endpoint`, `resume_dispatcher_endpoint`
and `operation_endpoints={"AddOperations": "https://example.com/delegate/operations/add"}`
on Operations. The operation_endpoints mapping accepts the six OperationActions
names. These optional HTTP(S) adapter URLs add invocationDelegation qualifiers;
they are unset in the template. The adapter handles HTTP path substitution,
request mapping, schema validation and invocation execution.

Bind `operation_history_reference` and `dispatch_event_history_reference` to
ModelReferences targeting the application's separate history submodels. Both
ReferenceElements are always declared under HistoryReferences and remain unset
when no target is given. History submodels and concept descriptions are not
bundled in this template.

### BaSyx Go operation delegation

The declarations follow the [BaSyx v1.1.5 delegation example](https://github.com/eclipse-basyx/basyx-go-components/tree/v1.1.5/examples/BaSyxDelegatedOperationsExample).
The configured URL belongs to an AAS-aware delegate adapter. This package
generates the declarations; it does not provide that adapter or a BaSyx server.
The dispatcher REST endpoints expect ordinary API payloads and need this
translation layer when called through BaSyx.

Set exactly one qualifier on each configured **Operation**, including operations
inside collections:

```json
{
  "type": "invocationDelegation",
  "valueType": "xs:string",
  "value": "https://example.com/delegate/operations/pause"
}
```

The generated template omits this qualifier until an endpoint is configured.
An empty-string qualifier is not a usable unset value: BaSyx rejects it at
invocation time. A collection-level qualifier does not configure its operations.

In [BaSyx v1.1.5's implementation](https://github.com/eclipse-basyx/basyx-go-components/blob/v1.1.5/internal/submodelrepository/api/operation_delegation.go),
the repository POSTs JSON to that exact URL with Content-Type application/json.
It sends an array of AAS OperationVariables, combining input and inoutput
arguments. For example, pausing an operation without optional metadata sends:

```json
[
  {
    "value": {
      "modelType": "Property",
      "idShort": "operation_id",
      "valueType": "xs:string",
      "value": "12345678-1234-5678-1234-567812345678"
    }
  }
]
```

This is the repository-to-delegate body. Clients invoking the AAS repository use
an OperationRequest object with inputArguments instead. Dispatcher pause/resume
have no inputs, so their delegate receives `[]`. Collection and list arguments
remain nested AAS elements, and Blob values contain base64-encoded bytes.
BaSyx also converts value-only invocations to AAS variables before delegation.

The delegate validates and translates these inputs, calls the dispatcher, then
returns HTTP 200 with an array of AAS OperationVariables containing
HttpStatusCode and Response. HttpStatusCode is an xs:int Property whose full
metadata value is a lexical string, such as `"200"`. Response is an
application/json Blob containing the complete upstream JSON as UTF-8 bytes,
base64-encoded in AAS JSON. BaSyx also accepts an OperationResult object with
outputArguments containing that same variable array; a raw dispatcher JSON
response is not the delegation response format.

Documented upstream errors are carried in these output variables, including
their original status code. Adapter failures use the AAS invocation result or
a delegate HTTP error. A completed delegation does not establish that the
upstream action succeeded; clients must inspect HttpStatusCode.

HttpMethod, ApiPath, InputRequired, OpenApiSchema and OpenApiResponses are this
contract's adapter metadata. BaSyx's delegation transport does not interpret
them, substitute operation_id into a route, or validate those OpenAPI schemas.
The delegate performs that mapping and validation.

Clients invoke the grouped actions using paths such as
`/submodels/<base64url-submodel-id>/submodel-elements/OperationActions.PauseOperation/invoke`.
Dispatcher controls use `Dispatcher.PauseDispatcher` and
`Dispatcher.ResumeDispatcher` in the same path position.

The BaSyx deployment must configure SMREPO_DELEGATION_TRUSTED_HOSTS for the
delegate host and port, including trusted resolved IP addresses as shown in the
example's [Docker Compose configuration](https://github.com/eclipse-basyx/basyx-go-components/blob/v1.1.5/examples/BaSyxDelegatedOperationsExample/docker-compose.yml).
This deployment setting is separate from the template.

## Identifiers

The template uses this release-specific raw GitHub URL for its Submodel `id`
and `administration.templateId` (exported as `TEMPLATE_ID`):

```text
https://raw.githubusercontent.com/JaFeKl/OperationDispatcher/operations-v0.1.0/src/operation_dispatcher_aas/submodel_templates/operations/V_0_1/operations_submodel_template.json
```

The URL will serve the JSON after the `operations-v0.1.0` release tag is
published. Keep that tag fixed so it identifies the same released template.

Each instance needs its own unique Submodel `id` and retains this URL in
`administration.templateId`. Its `semanticId` stays
`urn:sopl:operations:0:1:Operations`, identifying the shared contract. Element
semantic IDs use the draft namespace `urn:sopl:operations:0:1`, which has no web
resolver configured. Runtime API endpoints are configured separately.

## Versioning

Pin consumers to a versioned import or JSON artifact. Use `V_<major>_<minor>`
directories and corresponding semantic namespaces for future contract versions.
`VERSION` tracks the full contract version; patch releases fix implementation or
documentation without changing the contract. Unversioned exports in
`operation_dispatcher_aas.submodel_templates.operations` are pinned to V_0_1.

## Reuse the generated JSON

[operations_submodel_template.json](V_0_1/operations_submodel_template.json) contains
a complete AAS JSON environment with one Operations submodel, kind `Template`,
and administrative version `0`, revision `1`. Runtime values are unset. Queue
contains one operation prototype and CurrentOperation contains the same record
structure. Both dependency lists contain one dependency prototype. The payload
collections are extension points for application-specific fields.

The record fields themselves have no values. The collection/list prototypes must
be present to describe nested fields in an ordinary AAS JSON template: an empty
Queue can declare its item type, but cannot show that item's fields. Likewise,
an empty CurrentOperation cannot show its children. Prototypes are schema
examples, not queued or active runtime records; the instantiator removes them.

When creating an instance from JSON, assign a unique submodel identifier, set
kind to `Instance`, replace all list prototypes with actual records (or empty
lists), and clear CurrentOperation when none is active. Populate QueueSize from
the real queue, excluding the current operation. Python consumers can instead
use `instantiate_v_0_1`, which builds these instance values from a snapshot.

For Python builders, install this checkout with
`python -m pip install -e '.[aas]'`. The JSON and this documentation ship in the
wheel and source distribution. The published dispatcher 1.0.0 predates this
addition. Application adapters own payload schemas, asset identity, history
reference targets and deployment configuration.

Read the bundled artifact in an installed package without importing the SDK:

```python
import json
from importlib.resources import files

path = files("operation_dispatcher_aas").joinpath(
    "submodel_templates/operations/V_0_1/operations_submodel_template.json"
)
environment = json.loads(path.read_text(encoding="utf-8"))
submodel_template = environment["submodels"][0]
```

Regenerate the checked-in artifact from the repository root after builder edits:

```sh
PYTHONPATH=src python -m operation_dispatcher_aas.submodel_templates.operations.V_0_1
```

An optional output path writes the template elsewhere. Python callers can also
use the version package's `create_template()` and `write_template(path)` helpers.
The generated template contains no deployment URLs. All action invocation
signatures and both history ReferenceElements are included, with delegation
endpoints and reference targets unset. Applications implement execution.

Run standalone checks from the repository root:

```sh
python -m pip install -e '.[aas,dev]'
python -m pytest -q tests/test_aas_operations_v0_1.py
```
