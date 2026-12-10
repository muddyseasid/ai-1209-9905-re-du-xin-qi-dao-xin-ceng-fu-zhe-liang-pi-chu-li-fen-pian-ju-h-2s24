"""Strip coil intake subpackage public facade."""

from .dto import (
    CoilGaugeFrame,
    FrameRejectReason,
    IntakeBatchResult,
    IntakeConfig,
    IntakeValidationError,
    MaskedFrameRecord,
)
from .facade import StripCoilIntakeService

__all__ = [
    "CoilGaugeFrame",
    "FrameRejectReason",
    "IntakeBatchResult",
    "IntakeConfig",
    "IntakeValidationError",
    "MaskedFrameRecord",
    "StripCoilIntakeService",
]
