"""Generate the standalone Operations submodel template as AAS JSON."""

from pathlib import Path

from basyx.aas import model
from basyx.aas.adapter.json import write_aas_json_file

from ._model import reference
from .operationrecords import operation_template
from .operations import SEMANTIC_ID, TEMPLATE_ID, Operations


def create_template() -> model.Submodel:
    """Build a template with typed empty fields and complete list prototypes.

    Queue and dependency entries describe their item structure. Consumers replace
    them with instance data, including empty lists when no records are present.
    """
    elements = Operations(
        payload_builder=lambda _: model.SubmodelElementCollection("payload")
    ).elements()
    for index, element in enumerate(elements):
        if element.id_short == "QueueSize":
            element.value = None
        elif element.id_short == "Queue":
            element.value.append(operation_template())
        elif element.id_short == "CurrentOperation":
            current = operation_template()
            current.id_short = "CurrentOperation"
            elements[index] = current
    return model.Submodel(
        TEMPLATE_ID,
        id_short="Operations",
        kind=model.ModellingKind.TEMPLATE,
        administration=model.AdministrativeInformation(
            version="0", revision="1", template_id=TEMPLATE_ID
        ),
        semantic_id=reference(SEMANTIC_ID),
        description={
            "en": (
                "Operations 0.1 submodel template for an Operation Dispatcher. "
                "List entries are structure prototypes, not runtime records. "
                "Replace the identifier, set kind to Instance, populate runtime values "
                "and lists, and extend payload collections for your application."
            )
        },
        submodel_element=elements,
    )


def write_template(path: str | Path) -> None:
    """Write an AAS JSON environment containing the complete submodel template."""
    write_aas_json_file(
        path,
        model.DictIdentifiableStore([create_template()]),
        indent=2,
        sort_keys=True,
    )
