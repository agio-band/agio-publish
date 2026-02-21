"""
Block class for engine2.

A Block contains a sequence of steps that are executed together.
Blocks can have multiple instances of the same step (both instance and session steps).
"""
from __future__ import annotations

import logging
from typing import TYPE_CHECKING
from weakref import ref

from agio.tools import app

if TYPE_CHECKING:
    from agio_pipe.publish.instance import PublishInstance
    from .step import Step

logger = logging.getLogger(__name__)


class BlockError(Exception):
    """Base exception for block-related errors."""
    pass


class EmptyBlockError(BlockError):
    """Raised when a block has no steps."""
    pass


class StepDuplicationError(BlockError):
    """Raised when a step is duplicated in a block (when not allowed)."""
    pass


class Block:
    """
    Represents a block of steps to be executed together.

    A block can contain:
    - Multiple instance steps (executed per instance)
    - Multiple session steps (executed once for all)
    - Duplicate steps (same name can appear multiple times)

    Session steps must be synchronized: all instance steps before a session step
    must complete for all instances before the session step runs.
    """

    def __init__(
            self,
            name: str,
            steps: list[Step | dict],
            instance: PublishInstance | None = None
    ):
        self.name = name
        self._instance = None
        if instance:
            self.set_instance(instance)
        self.steps = []

        for s in steps:
            try:
                self.add_step(self._value_to_step(s))
            except SkipStepException:
                logger.info(f"Skipping {s.get('name', 'unknown') if isinstance(s, dict) else s}")
                continue

        if not self.steps:
            raise EmptyBlockError(f"Empty block {self.name}")

    def set_instance(self, instance: PublishInstance):
        """Set the instance for this block."""
        self._instance = ref(instance)

    @property
    def instance(self) -> PublishInstance | None:
        """Get the instance for this block."""
        return self._instance() if self._instance else None

    def __str__(self):
        return self.name

    def __repr__(self) -> str:
        return f'<Block {self.name}>'

    def _value_to_step(self, value: Step | dict) -> Step:
        """Convert a dict or Step object to a Step."""
        from .step import Step, StepType

        if isinstance(value, Step):
            return value
        elif isinstance(value, dict):
            app_names = value.pop('app_names', None)
            app_groups = value.pop('app_groups', None)

            if app_names or app_groups:
                if not app.filter_by_name_and_group(app_names, app_groups):
                    raise SkipStepException

            # Determine step type from the executor class attribute
            step_type = StepType.INSTANCE  # Default
            step_name = value.get('name')

            if step_name:
                try:
                    from .base_step_executor import BaseStepExecutor
                    executor_class = BaseStepExecutor.get_by_name(step_name)
                    # Get step type from class attribute
                    if getattr(executor_class, 'session', False):
                        step_type = StepType.SESSION
                    else:
                        step_type = StepType.INSTANCE
                except NameError:
                    # Class not found, will be handled later
                    pass

            # Handle labels: support both 'label' (string) and 'labels' (list)
            labels = value.pop('labels', None)
            single_label = value.pop('label', None)
            if single_label and not labels:
                labels = [single_label]
            
            # Create step with determined type
            step = Step(**value, step_type=step_type, labels=labels)
            return step
        else:
            raise TypeError(f"Step {value} is not a Step or dict")

    def add_step(self, step: dict | Step) -> None:
        """Add a step to the block."""
        step = self._value_to_step(step)
        # Duplicates are allowed in engine2
        self.steps.append(step)

    def find_step(self, name: str, index: int = 0) -> Step | None:
        """
        Find a step by name.

        Args:
            name: Step name to find
            index: Which occurrence to return (0 = first)
        """
        count = 0
        for step in self.steps:
            if step.name == name:
                if count == index:
                    return step
                count += 1
        return None

    def find_all_steps(self, name: str) -> list[Step]:
        """Find all steps with the given name."""
        return [step for step in self.steps if step.name == name]

    def get_session_steps(self) -> list[Step]:
        """Get all session steps in this block."""
        return [step for step in self.steps if step.is_session_step]

    def get_instance_steps(self) -> list[Step]:
        """Get all instance steps in this block."""
        return [step for step in self.steps if step.is_instance_step]

    def get_step_order(self, step: Step) -> int:
        """Get the position of a step in the block."""
        try:
            return self.steps.index(step)
        except ValueError:
            return -1


class SkipStepException(Exception):
    """Exception to skip a step during block creation."""
    pass
