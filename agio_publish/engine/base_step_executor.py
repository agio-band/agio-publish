"""
Base step executor classes for engine2.

Two base classes:
- InstanceStepBase: for steps executed per instance
- SessionStepBase: for steps executed once for all instances
"""
from __future__ import annotations

import copy
import logging
from abc import ABC, abstractmethod
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path
from typing import Any, TYPE_CHECKING
from uuid import uuid4
from agio.core.chips import chips_hub
from .utils import StepOutput

if TYPE_CHECKING:
    from .context import ExecutionContext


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
    _is_session_step: bool = None
    is_auto_step: bool = False

    def __init__(self, **kwargs) -> None:
        self.id: str = str(uuid4())
        self._kwargs = copy.deepcopy(kwargs)
        self._kwargs.pop('name', None)
        self._options = self._kwargs.pop('options', None) or {}
        self._context: ExecutionContext | None = None
        self.logger = logging.getLogger(type(self).__name__)

    def __str__(self):
        return self.name

    def __repr__(self):
        return f"{self.__class__.__name__}[{self.name}]"

    def validate_options(self):
        pass

    def execute_with_context(self, context: ExecutionContext, **kwargs) -> Any:
        self._context = context
        return self.execute(**kwargs)

    @property
    def context(self):
        return self._context

    @property
    def options(self):
        return self._options

    @property
    def settings(self):
        return self.context.session.settings

    @abstractmethod
    def execute(self, **kwargs) -> None:
        """Execute the step"""

    def rollback(self, context: ExecutionContext) -> None:
        """Rollback changes in case of failure"""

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
        return self.context.get_step_value(self.context.current_step, key, default)

    def set_context_value(self, key: str, value: Any) -> None:
        self.context.set_step_value(self.context.current_step, **{key: value})

    # utils
    def map_instances_by_tasks(self) -> dict:
        task_map = defaultdict(list)
        for inst in self.context.session.iter_instances():
            task_map[inst.task].append(inst)
        return task_map

class InstanceStepBase(BaseStepExecutor):
    """
    Base class for instance steps (executed per instance).
    """
    _is_session_step = False

    def _get_local_path(self) -> Path:
        """Get the base path for this step's temp/output directories."""
        if self.is_session_step:
            return self.context.session.tempdir / f"step-{self.context.current_step.order}-{self.name}-{self.id}"
        else:
            return (
                    self.context.session.tempdir /
                    f"inst-{self.context.current_instance.id}" /
                    f"step-{self.context.current_step.order}-{self.name}-{self.id}"
            )

    @property
    def tempdir(self) -> Path:
        """Get the temp directory for this step."""
        path = self._get_local_path() / 'temp'
        path.mkdir(parents=True, exist_ok=True)
        return path

    @property
    def output_dir(self) -> Path:
        """Get the output directory for this step."""
        path = self._get_local_path() / 'output'
        path.mkdir(parents=True, exist_ok=True)
        return path

    def set_output(self, data: list|str|Path, append=False):
        if isinstance(data, str):
            data = [data]
        return self.context.set_step_output(data, append=append, tags=self.output_tags)

    @property
    def output_tags(self):
        out = self._kwargs.get('outputs', {})
        return [x['tag'] for x in out]

    @property
    def input_tags(self):
        inp = self._kwargs.get('inputs', {})
        return [x['tag'] for x in inp]

    def get_inputs(self, current_instance: bool = False, get_all: bool = False) -> list[StepOutput]:
        """
        Get outputs from previous steps.
        
        """
        return self.context.get_instance_output(
            self.context.current_instance if (current_instance or not bool(self.input_tags)) else None,
            tags=self.input_tags, get_all=get_all
        )

    def get_instance_sources(self):
        return self.context.current_instance.sources


class SessionStepBase(BaseStepExecutor):
    """
    Base class for session steps (executed once for all instances).
    """
    _is_session_step = True

    def get_inputs(self) -> list:
        output_list = []
        for inst in self.context.instances:
            output = self.context.get_instance_output(inst, tag=self.input_tag)
            if output:
                output_list.append(output)
        return output_list
