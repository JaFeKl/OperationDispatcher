"""AAS references and UTC timestamp validation used by Operations."""

import re
from datetime import datetime, timedelta

from basyx.aas import model


def reference(identifier: str) -> model.ExternalReference:
    return model.ExternalReference(
        (model.Key(model.KeyTypes.GLOBAL_REFERENCE, identifier),)
    )


def utc_text(value: str) -> datetime:
    """Validate explicit UTC text; returned datetime is for comparisons only."""
    if not isinstance(value, str) or not re.fullmatch(
        r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,9})?(?:Z|\+00:00)", value
    ):
        raise ValueError(f"Expected an ISO 8601 UTC timestamp: {value!r}")
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.utcoffset() != timedelta(0):
        raise ValueError("Timestamp must specify UTC")
    return parsed
