"""
Exceptions for engine2.
"""
from __future__ import annotations


class EngineError(Exception):
    """Base exception for engine2 errors."""
    pass


class ExecutionPlanError(EngineError):
    """Error building or executing the execution plan."""
    pass


class BlockOrderError(ExecutionPlanError):
    """Error in block ordering or dependencies."""
    pass


class StepOrderError(ExecutionPlanError):
    """Error in step ordering or dependencies within a block."""
    pass


class CycleDetectedError(ExecutionPlanError):
    """Circular dependency detected in blocks or steps."""
    pass


class EmptyBlockError(EngineError):
    """A block has no steps."""
    pass


class RunnerSuspendedError(EngineError):
    """Execution was suspended (user requested pause)."""
    pass


class SkipStepException(EngineError):
    """Exception to skip a step during execution."""
    pass


class StepNotFoundError(EngineError):
    pass

class DependencyError(EngineError):
    """Error resolving step dependencies."""
    pass


class PublishProcessingError(EngineError):
    """General processing error during publish execution."""
    pass


class BlockError(Exception):
    """Base exception for block-related errors."""
    pass


class StepDuplicationError(BlockError):
    """Raised when a step is duplicated in a block (when not allowed)."""
    pass
