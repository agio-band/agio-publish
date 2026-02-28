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
    from .base_step_executor import BaseStepExecutor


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
            id: str | None = None,
            status: StepStatus = StepStatus.PENDING,
            order: int = 0,
            block_order: int = 0,  # Position within the block
            **kwargs
    ):
        self.name = name
        self.step_type = step_type
        self.options = options or {}
        self.id = id or str(uuid.uuid4())
        self.status = status
        self.order = order  # Global order in execution plan
        self.block_order = block_order  # Order within block
        self._kwargs = kwargs

        if not isinstance(options, (dict, type(None))):
            raise TypeError('options must be a dict or None')

    def __str__(self):
        return self.name

    def __repr__(self) -> str:
        return f'<Step {self.name} ({self.step_type})>'

    def __eq__(self, other):
        if not isinstance(other, Step):
            return False
        return self.name == other.name and self.order == other.order

    def __hash__(self):
        return hash((self.name, self.step_type, self.id))

    @property
    def is_session_step(self) -> bool:
        return self.step_type == StepType.SESSION

    @property
    def is_instance_step(self) -> bool:
        return self.step_type == StepType.INSTANCE

    @cached_property
    def executor_class(self) -> type[BaseStepExecutor]:
        from .base_step_executor import BaseStepExecutor
        return BaseStepExecutor.get_by_name(self.name)

    def get_execution_class(self) -> BaseStepExecutor:
        return self.executor_class(optopns=self.options, **self._kwargs)

    @property
    def key(self) -> str:
        if not self.order:
            raise ValueError('Order is not applied yet')
        return f"{self.order}:{self.id}"

    @property
    def inputs(self) -> list[dict]:
        """Get input tag dependencies: [{tag: 'name'}, ...]"""
        return self._kwargs.get('inputs', [])

    @property
    def outputs(self) -> list[dict]:
        """Get output tags: [{tag: 'name'}, ...]"""
        return self._kwargs.get('outputs', [])

    def get_dependencies(self) -> list[str]:
        """Get list of input tag names this step depends on."""
        return [inp['tag'] for inp in self.inputs if 'tag' in inp]

    def get_output_tags(self) -> list[str]:
        """Get list of output tag names this step produces."""
        return [out['tag'] for out in self.outputs if 'tag' in out]

    @classmethod
    def for_class(
            cls,
            step_class: type[BaseStepExecutor],
            step_type: StepType = None,
            options: dict | None = None,
            **kwargs
    ) -> Step:
        if step_type is None:
            step_type = StepType.SESSION if step_class._is_session_step else StepType.INSTANCE
        return cls(
            name=step_class.name,
            step_type=step_type,
            options=options or {},
            **kwargs
        )

