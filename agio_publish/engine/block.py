from __future__ import annotations

from typing import TYPE_CHECKING
from weakref import ref

from .step import Step
from ..exceptions import PublishProcessingError

if TYPE_CHECKING:
    from agio_pipe.publish.instance import PublishInstance



class Block:
    def __init__(self, name: str, steps: list[Step | dict], instance: PublishInstance | None = None):
        self.name = name
        self._instance = None
        if instance:
            self.set_instance(instance)

        self.steps = [self._value_to_step(s) for s in steps]
        if not self.steps:
            raise PublishProcessingError(f"Empty block {self.name}")

    def set_instance(self, instance: PublishInstance):
        self._instance = ref(instance)

    @property
    def instance(self):
        return self._instance() if self._instance else None

    def __str__(self):
        return self.name

    def __repr__(self) -> str:
        return f'<Block {self.name}>'

    def _value_to_step(self, value: Step | dict) -> Step:
        if isinstance(value, Step):
            return value
        elif isinstance(value, dict):
            return Step(**value)  # , block=self)
        else:
            raise TypeError(f"Step {value} is not a Step or dict")

    def add_step(self, step: dict | Step) -> None:
        step = self._value_to_step(step)
        if step in self.steps:
            raise PublishProcessingError("Step duplication error")
        self.steps.append(step)

    def find_step(self, name: str) -> Step | None:
        for step in self.steps:
            if step.name == name:
                return step
        return None
