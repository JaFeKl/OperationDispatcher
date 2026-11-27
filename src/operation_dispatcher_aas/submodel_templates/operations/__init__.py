"""Compatibility exports pinned to Operations V_0_1.

New consumers should import a version explicitly. This alias will not follow
future versions automatically.
"""

from .V_0_1 import (
    BASE,
    SEMANTIC_ID,
    TEMPLATE_ID,
    VERSION,
    DispatcherState,
    Operations,
    create_template,
    instantiate_v_0_1,
    write_template,
)

__all__ = [
    "BASE",
    "SEMANTIC_ID",
    "TEMPLATE_ID",
    "VERSION",
    "DispatcherState",
    "Operations",
    "create_template",
    "instantiate_v_0_1",
    "write_template",
]
