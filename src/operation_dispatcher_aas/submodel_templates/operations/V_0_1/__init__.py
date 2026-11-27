"""Operations 0.1 blueprint for Operation Dispatcher; currently unreleased."""

from .operations import (
    BASE,
    SEMANTIC_ID,
    TEMPLATE_ID,
    DispatcherState,
    Operations,
    instantiate_v_0_1,
)
from .template import create_template, write_template

VERSION = "0.1.0"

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
