from __future__ import annotations

import uuid
from enum import StrEnum
from functools import cached_property

from .base_step_executor import BaseStepExecutor, DependOutputStep


class StepStatus(StrEnum):
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    SUSPENDED = "SUSPENDED"
    FAILED = "FAILED"
    SUCCESS = "SUCCESS"


class Step:
    def __init__(self,
                 name: str,
                 options: dict = None,
                 depends_on: list[dict] = None,
                 id: str = None,
                 status: StepStatus = StepStatus.PENDING,
                 order: int = 0
                 ):
        self.name = name
        self.options = options or {}
        self.depends_on = depends_on or []
        self.id = id or str(uuid.uuid4())
        self.status = status
        self.order = order
        if not isinstance(options, dict|None):
            raise TypeError('options must be a dict')

    def __str__(self):
        return self.name

    def __repr__(self) -> str:
        return f'<Step {self.name}>'

    @cached_property
    def cls(self) -> type[BaseStepExecutor]:
        return BaseStepExecutor.get_by_name(self.name)

    @property
    def is_batch(self) -> bool:
        return bool(self.options.get("batch", self.cls.batch))

    @property
    def is_strict(self) -> bool:
        return bool(self.options.get("strict", self.cls.strict))

    @property
    def is_auto_step(self) -> bool:
        return self.cls.is_auto_step

    def get_execution_class(self) -> BaseStepExecutor:
        return self.cls(self.options)

    def __eq__(self, other: Step) -> bool:
        return self.name == other.name

    def get_dependencies(self) -> list[DependOutputStep]:
        """
        Return list of dependencies as (instance_name, step_name).
        Supports new format: list of dicts with 'instance' and 'step' keys.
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
                    f"expected dict with 'instance' and 'step' keys"
                )

            if 'instance' in d and 'step' in d:
                dependencies.append(DependOutputStep(**d))
            else:
                raise ValueError(
                    f"{self.__class__.__name__} has invalid depends_on dict format: {d!r}; "
                    f"expected {{'instance': '...', 'step': '...'}}"
                )
        return dependencies

    @property
    def key(self) -> str:
        if not self.order:
            raise ValueError('Order is not applauded yet')
        return str(self.order)

    @classmethod
    def for_class(cls, step_class: type[BaseStepExecutor], options: dict = None, **kwargs) -> Step:
        step = Step(name=step_class.name, options=options or {}, **kwargs)
        return step
