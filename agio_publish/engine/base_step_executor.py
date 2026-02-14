from __future__ import annotations

import logging
from abc import ABC, abstractmethod
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable, TYPE_CHECKING
from uuid import uuid4

from agio.core.chips import chips_hub

if TYPE_CHECKING:
    from .context import ExecutionContext

@dataclass(slots=True)
class DependOutputStep:
    instance: str
    step: str


class BaseStepExecutor(ABC):
    name: str = None
    batch: bool = None
    strict: bool = None
    is_auto_step: bool = False

    def __init__(self, options: dict | None = None) -> None:
        self.id: str = str(uuid4())
        self.options = options or {}
        self.context: ExecutionContext|None = None
        self.logger = logging.getLogger(type(self).__name__)

    def __str__(self):
        return self.name

    def __repr__(self):
        return f"{self.__class__.__name__}[{self.name}]"

    def execute_with_context(self, context: ExecutionContext, **kwargs) -> Any:
        self.context = context
        return self.execute(**kwargs)


    @property
    def settings(self):
        return self.context.session.settings

    def _get_generic_path(self):
        if self.is_batch:
            return self.context.session.tempdir/f"step-{self.context.current_step.order}-{self.id}"
        else:
            return self.context.session.tempdir/f"inst-{self.context.current_instance.id}"/f"step-{self.context.current_step.order}-{self.id}"

    @property
    def tempdir(self):
        return self._get_generic_path() / 'temp'

    @property
    def output_dir(self):
        return self._get_generic_path() / 'output'

    @abstractmethod
    def execute(self, **kwargs) -> None:
        """Execute the step."""

    def rollback(self, context: ExecutionContext) -> None:
        """Rollback changes in case of failure."""
        
    @property
    def is_batch(self):
        return self.options.get("batch", self.batch)

    @classmethod
    def get_by_name(cls, name: str) -> type[BaseStepExecutor]:
        for chip in chips_hub.get_collection('publish_steps'):
            if chip.name == name:
                return chip
        raise NameError(f"Step name '{name}' not found")

    def get_context_value(self, key: str, default=None) -> Any:
        return self.context.get_step_value(self.context.current_step, key, default)

    def set_context_value(self, key: str, value: Any) -> None:
        self.context.set_step_value(self.context.current_step, **{key: value})

    def map_instances_by_tasks(self):
        task_map = defaultdict(list)
        for inst in self.context.session.iter_instances():
            task_map[inst.task].append(inst)
        return task_map


class SingleStepBase(BaseStepExecutor):
    is_batch: bool = False

    def get_inputs(self) -> list:
        return self.context.get_instance_outputs(self.context.current_instance)

    def get_depend_steps(self) -> list[DependOutputStep]:
        dep = self.options.get("depends_on")
        if not dep:
            return [] # Empty list if no dependencies
        dependencies: list[DependOutputStep] = []
        for d in dep:
            if 'instance' in d and 'step' in d:
                dependencies.append(DependOutputStep(**d))
            else:
                raise ValueError(
                    f"{self.__class__.__name__} has invalid depends_on dict format: {d!r}; "
                    f"expected {{'instance': '...', 'step': '...'}}"
                )
        return dependencies


class BatchStepBase(BaseStepExecutor):
    is_batch: bool = True
    strict: bool = False

    def get_inputs(self) -> list:
        output_list = []
        for inst in self.context.instances:
            output = self.context.get_instance_outputs(inst)
            if output:
                output_list.append(output)
        return output_list

    @property
    def is_strict(self):
        return self.options.get("strict", self.strict)
