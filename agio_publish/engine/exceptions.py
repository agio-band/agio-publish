"""
Exceptions for engine2.
"""


class Engine2Error(Exception):
    """Base exception for engine2 errors."""
    pass


class ExecutionPlanError(Engine2Error):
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


class EmptyBlockError(Engine2Error):
    """A block has no steps."""
    pass


class RunnerSuspendedError(Engine2Error):
    """Execution was suspended (user requested pause)."""
    pass


class SkipStepException(Exception):
    """Exception to skip a step during execution."""
    pass


class DependencyError(Engine2Error):
    """Error resolving step dependencies."""
    pass


class PublishProcessingError(Engine2Error):
    """General processing error during publish execution."""
    pass
