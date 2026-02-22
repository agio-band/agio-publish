"""
Step classes for engine2.

Two types of steps:
- InstanceStep: executed individually for each instance (like single-step)
- SessionStep: executed once for all instances together (like batch-strict-step)
"""
from __future__ import annotations

import uuid
from enum import StrEnum
from functools import cached_property
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .base_step_executor import BaseStepExecutor2


class StepStatus(StrEnum):
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    SUSPENDED = "SUSPENDED"
    FAILED = "FAILED"
    SUCCESS = "SUCCESS"


class StepType(StrEnum):
    INSTANCE = "INSTANCE"  # Individual execution per instance
    SESSION = "SESSION"  # Single execution for all instances


class Step:
    """
    Represents a logical step in the execution plan.

    Steps can be:
    - InstanceStep: executed separately for each instance
    - SessionStep: executed once for all instances together (cannot be split)
    """

    def __init__(
            self,
            name: str,
            step_type: StepType = StepType.INSTANCE,
            options: dict | None = None,
            depends_on: list[dict] | None = None,
            id: str | None = None,
            status: StepStatus = StepStatus.PENDING,
            order: int = 0,
            block_order: int = 0,  # Position within the block
            labels: list[str] | None = None,  # Optional labels for dependency resolution
            **kwargs
    ):
        self.name = name
        self.step_type = step_type
        self.options = options or {}
        self.depends_on = depends_on or []
        self.id = id or str(uuid.uuid4())
        self.status = status
        self.order = order  # Global order in execution plan
        self.block_order = block_order  # Order within block
        self.labels = labels or []  # List of labels for dependency resolution

        if not isinstance(options, (dict, type(None))):
            raise TypeError('options must be a dict or None')

    def __str__(self):
        return self.name

    def __repr__(self) -> str:
        return f'<Step {self.name} ({self.step_type})>'

    def __eq__(self, other):
        if not isinstance(other, Step):
            return False
        return self.name == other.name and self.step_type == other.step_type

    def __hash__(self):
        return hash((self.name, self.step_type, self.id))

    @property
    def is_session_step(self) -> bool:
        """Session steps execute once for all instances together."""
        # Check explicit step_type first (set during creation)
        if self.step_type == StepType.SESSION:
            return True
        return False

    @property
    def is_instance_step(self) -> bool:
        """Instance steps execute individually per instance."""
        # Check explicit step_type first (set during creation)
        if self.step_type == StepType.INSTANCE:
            return True
        return False

    @cached_property
    def executor_class(self) -> type[BaseStepExecutor2]:
        from .base_step_executor import BaseStepExecutor
        return BaseStepExecutor.get_by_name(self.name)

    def get_execution_class(self) -> BaseStepExecutor2:
        return self.executor_class(self.options)

    def get_dependencies(self) -> list[DependOutputStep]:
        """
        Return list of dependencies as (instance_name, step_name, label).
        Supports format: list of dicts with:
        - 'instance' and 'step' keys (classic format)
        - 'instance' and 'label' keys (dependency on any step with the label)
        
        Note: 'step' and 'label' are mutually exclusive - only one can be specified.
        """
        dep = self.options.get("depends_on")
        if not dep:
            return []

        if not isinstance(dep, list):
            raise ValueError(
                f"{self.__class__.__name__} has invalid depends_on={dep!r}; "
                f"expected list of dicts"
            )

        dependencies: list[DependOutputStep] = []
        for d in dep:
            if not isinstance(d, dict):
                raise ValueError(
                    f"{self.__class__.__name__} has invalid depends_on item: {d!r}; "
                    f"expected dict with 'instance' and one of 'step' or 'label'"
                )

            if 'instance' not in d:
                raise ValueError(
                    f"{self.__class__.__name__} has invalid depends_on dict format: {d!r}; "
                    f"'instance' is required"
                )
            
            has_step = 'step' in d and d['step'] is not None
            has_label = 'label' in d and d['label'] is not None
            
            if has_step and has_label:
                raise ValueError(
                    f"{self.__class__.__name__} has invalid depends_on dict format: {d!r}; "
                    f"'step' and 'label' are mutually exclusive, specify only one"
                )
            
            if not has_step and not has_label:
                raise ValueError(
                    f"{self.__class__.__name__} has invalid depends_on dict format: {d!r}; "
                    f"either 'step' or 'label' is required"
                )
            
            # Support both formats: with step or with label (not both)
            dependencies.append(DependOutputStep(**d))
        return dependencies

    @property
    def key(self) -> str:
        if not self.order:
            raise ValueError('Order is not applied yet')
        return f"{self.order}:{self.id}"

    @classmethod
    def for_class(
            cls,
            step_class: type[BaseStepExecutor2],
            step_type: StepType = None,
            options: dict | None = None,
            **kwargs
    ) -> Step:
        """Create a Step from a step executor class."""
        if step_type is None:
            # Auto-detect from class
            step_type = StepType.SESSION if step_class.session else StepType.INSTANCE
        return cls(
            name=step_class.name,
            step_type=step_type,
            options=options or {},
            **kwargs
        )


class DependOutputStep:
    """Represents a dependency on another step's output."""

    def __init__(self, instance: str, step: str | None = None, label: str | None = None):
        self.instance = instance
        self.step = step  # Optional: if not specified, dependency is on instance's block (any step with the label)
        self.label = label  # Optional label for dependency resolution

    def __str__(self):
        parts = [self.instance]
        if self.step:
            parts.append(self.step)
        if self.label:
            parts.append(f"[{self.label}]")
        return ".".join(parts)

    def __repr__(self):
        if self.label:
            if self.step:
                return f'<DependOutputStep {self.instance}.{self.step}[{self.label}]>'
            return f'<DependOutputStep {self.instance}[{self.label}]>'
        if self.step:
            return f'<DependOutputStep {self.instance}.{self.step}>'
        return f'<DependOutputStep {self.instance}>'

    def __eq__(self, other):
        if not isinstance(other, DependOutputStep):
            return False
        return (self.instance == other.instance and
                self.step == other.step and
                self.label == other.label)

    def __hash__(self):
        return hash((self.instance, self.step, self.label))
