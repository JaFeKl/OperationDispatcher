"""Versioned AAS invocation signatures, independent of deployment endpoints.

action_signatures.json owns the complete input and response schemas. Qualifiers
describe the adapter contract; they do not execute requests or validate inputs.
"""

from copy import deepcopy
from functools import cache
from importlib.resources import files
import json
from urllib.parse import urlsplit

from basyx.aas import model
from basyx.aas.adapter.json import AASFromJsonDecoder


OPERATION_ACTION_NAMES = (
    "AddOperations",
    "CancelOperation",
    "CompleteOperation",
    "PauseOperation",
    "ResumeOperation",
    "UpdateOperation",
)


@cache
def _signatures() -> dict[str, model.Operation]:
    path = files(__package__).joinpath("action_signatures.json")
    return json.loads(path.read_text(encoding="utf-8"), cls=AASFromJsonDecoder)


def operation_action(name: str, endpoint: str | None = None) -> model.Operation:
    """Return a signature bound, if requested, to a BaSyx delegate endpoint.

    BaSyx POSTs an array of AAS OperationVariables to this URL. The delegate
    translates these to the dispatcher API and returns AAS output variables;
    HttpMethod and ApiPath are adapter metadata, not BaSyx routing instructions.
    """
    operation = deepcopy(_signatures()[name])
    if endpoint is not None:
        url = urlsplit(endpoint)
        if (
            url.scheme not in {"http", "https"}
            or not url.hostname
            or url.username is not None
            or url.password is not None
            or url.query
            or url.fragment
        ):
            raise ValueError(
                "Operation endpoint must be HTTP(S) without credentials, query or fragment"
            )
        operation.qualifier.add(model.Qualifier("invocationDelegation", str, endpoint))
    return operation
