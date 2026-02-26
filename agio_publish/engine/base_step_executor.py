"""
Base step executor classes for engine2.

Two base classes:
- InstanceStepBase: for steps executed per instance
- SessionStepBase: for steps executed once for all instances
"""
from __future__ import annotations

import logging
from abc import ABC, abstractmethod
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path
from typing import Any, TYPE_CHECKING
from uuid import uuid4
from agio.core.chips import chips_hub

if TYPE_CHECKING:
    from .context import ExecutionContext


@dataclass(slots=True)
class DependOutputStep:
    instance: str
    step: str = None
    label: str = None


class BaseStepExecutor(ABC):
    """
    Base class for all step executors in engine2.

    Class attributes:
    - name: Step name (must be defined in subclasses)
    - session: If True, this is a session step (executed once for all)
               If False, this is an instance step (executed per instance)
    - strict: If True, step cannot be split (only relevant for session steps)
    - is_auto_step: If True, this is an auto-generated step (like start/end block)
    """
    name: str = None
    _is_session_step: bool = None  # True = session step, False = instance step
    strict: bool = True  # Session steps are always strict (cannot be split)
    is_auto_step: bool = False

    def __init__(self, options: dict | None = None) -> None:
        self.id: str = str(uuid4())
        self.options = options or {}
        self.context: ExecutionContext | None = None
        self.logger = logging.getLogger(type(self).__name__)

    def __str__(self):
        return self.name

    def __repr__(self):
        return f"{self.__class__.__name__}[{self.name}]"

    def execute_with_context(self, context: ExecutionContext, **kwargs) -> Any:
        """Execute the step with the given context."""
        self.context = context
        return self.execute(**kwargs)

    @property
    def settings(self):
        return self.context.session.settings

    def _get_generic_path(self) -> Path:
        """Get the base path for this step's temp/output directories."""
        if self.is_session_step:
            # Session step: one directory for all instances
            return self.context.session.tempdir / f"step-{self.context.current_step.order}-{self.id}"
        else:
            # Instance step: separate directory per instance
            return (
                    self.context.session.tempdir /
                    f"inst-{self.context.current_instance.id}" /
                    f"step-{self.context.current_step.order}-{self.id}"
            )

    @property
    def tempdir(self) -> Path:
        """Get the temp directory for this step."""
        path = self._get_generic_path() / 'temp'
        path.mkdir(parents=True, exist_ok=True)
        return path

    @property
    def output_dir(self) -> Path:
        """Get the output directory for this step."""
        path = self._get_generic_path() / 'output'
        path.mkdir(parents=True, exist_ok=True)
        return path

    @abstractmethod
    def execute(self, **kwargs) -> None:
        """Execute the step. Must be implemented by subclasses."""

    def rollback(self, context: ExecutionContext) -> None:
        """Rollback changes in case of failure. Override in subclasses if needed."""
        pass

    @property
    def is_session_step(self) -> bool:
        """Check if this is a session step."""
        return self._is_session_step

    @property
    def is_instance_step(self) -> bool:
        """Check if this is an instance step."""
        return not self.is_session_step

    @classmethod
    def get_by_name(cls, name: str) -> type[BaseStepExecutor]:
        """Get step executor class by name from the chips hub."""
        for chip in chips_hub.get_collection('publish_steps'):
            if chip.name == name:
                return chip
        raise NameError(f"Step name '{name}' not found")

    def get_context_value(self, key: str, default=None) -> Any:
        """Get a value from the step context."""
        return self.context.get_step_value(self.context.current_step, key, default)

    def set_context_value(self, key: str, value: Any) -> None:
        """Set a value in the step context."""
        self.context.set_step_value(self.context.current_step, **{key: value})

    def map_instances_by_tasks(self) -> dict:
        """Group instances by their task."""
        task_map = defaultdict(list)
        for inst in self.context.session.iter_instances():
            task_map[inst.task].append(inst)
        return task_map

    def set_output(self, data: list|str, append=False):
        if isinstance(data, str):
            data = [data]
        return self.context.set_instance_outputs(data, append=append, labels=self.output_labels)

    @property
    def output_labels(self):
        return self.options.get('labels')

    # @property
    # def input_label(self):
    #     return self.options.get('input_label')


class InstanceStepBase(BaseStepExecutor):
    """
    Base class for instance steps (executed per instance).
    """
    session: bool = False

    def get_inputs(self, label: str = None) -> list:
        """Get outputs from previous steps for the current instance."""
        return self.context.get_instance_outputs(self.context.current_instance, label=label)

    def get_sources(self):
        return self.context.current_instance.sources

    def get_options(self) -> dict:
        """
        Get options for the current step of the current instance.
        """
        return self.options

    def get_depend_steps(self) -> list[DependOutputStep]:
        """Get dependency steps."""
        dep = self.options.get("depends_on")
        if not dep:
            return []

        dependencies: list[DependOutputStep] = []
        for d in dep:
            if 'instance' in d and ('step' in d or 'label' in d):
                dependencies.append(DependOutputStep(**d))
            else:
                raise ValueError(
                    f"{self.__class__.__name__} has invalid depends_on dict format: {d!r}; "
                    f"expected: {{'instance': '...', 'step': '...'}} or "
                    f"{{'instance': '...', 'label': '...'}} "
                )
        return dependencies


class SessionStepBase(BaseStepExecutor):
    """
    Base class for session steps (executed once for all instances).
    Session steps are always strict - they cannot be split.
    """
    session: bool = True
    strict: bool = True

    def get_inputs(self) -> list:
        """Get outputs from previous steps for all instances."""
        output_list = []
        for inst in self.context.instances:
            output = self.context.get_instance_outputs(inst)
            if output:
                output_list.append(output)
        return output_list

    def get_instances_with_step(self, step_name: str) -> list:
        """
        Get list of instances that have the specified step in their current block.
        Used when a session step is not present in all instances.
        Returns List of instances that have the step in their block
        """
        instances_with_step = []
        for inst in self.context.instances:
            # Get the block for this specific instance
            block = self.context._get_instance_block(inst)
            if block:
                # Check if this instance's block has the step
                for step in block.steps:
                    if step.name == step_name:
                        instances_with_step.append(inst)
                        break
        return instances_with_step

    def get_instance_options(self, instance, step_name: str) -> dict | None:
        """
        Get options for a specific step of an instance.
        """
        return self.context.get_instance_options(instance, step_name)

    def get_all_instance_options(self, step_name: str) -> dict:
        """
        Get options for a specific step from all instances.
        Returns a mapping of instance -> options for the given step name.
        """
        return self.context.get_all_instance_options(step_name)
