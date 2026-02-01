from __future__ import annotations

import traceback
from collections import defaultdict
from datetime import datetime
from pathlib import Path
from typing import Any

from agio.core.events import emit
from agio_pipe.publish.instance import PublishInstance
from agio_pipe.publish.publish_session import PublishSession as Session
from .block import Block
from .step import Step, StepStatus
from ..exceptions import DependencyError, RunnerSuspendedError


class ExecutionContext:
    def __init__(
        self, 
        session: Session,
    ):
        self._session = session
        self._instances = None
        self._step = None
        self._block = None
        self.load()

    def __str__(self):
        return f"B:{self._block.name}/s:{self._step.name}"

    def __repr__(self):
        return f"<{self.__class__.__name__} {str(self)}>"

    def __call__(self, instances: list[PublishInstance], block: Block, step: Step):
        self._instances = instances
        self._block = block
        self._step = step
        return self

    def __clear_objects(self):
        self._instances = None
        self._block = None
        self._step = None

    def __enter__(self):
        emit('pipe.publish.step_execute_begin', {'context': self})

    def __exit__(self, exc_type, exc_val, exc_tb):
        if isinstance(exc_val, RunnerSuspendedError):
            self.mark_step_suspended(self.current_step)
            return_value = False
        elif exc_type is None:
            self.mark_step_success(self.current_step)
            return_value = True
        else:
            self.mark_step_failed(self.current_step, exc_val, traceback_str=traceback.format_exc())
            return_value = False
        self.dump()
        self.__clear_objects()
        return return_value

    # identity

    @property
    def session(self) -> Session:
        return self._session

    @property
    def current_block(self) -> Block:
        return self._block

    @property
    def current_step(self) -> Step:
        return self._step

    @property
    def instances(self) -> list[PublishInstance]:
        """List of instances for current execution (batch or single)."""
        return self._instances

    # context data

    @property
    def session_data(self) -> dict:
        """Read/Write access to global session context."""
        return self._session.data.get('context', {})

    @property
    def current_instance(self) -> PublishInstance:
        """Helper for single-instance context. Raises error if batch/multiple."""
        if self.current_step.is_batch:
            raise ValueError(f"Current step is batch, there a no current instance. Use iteration over instances")
        return self._instances[0]

    @property
    def current_instance_data(self) -> dict:
        """Read/Write access to current instance data (single instance only)."""
        return self.current_instance.data

    def set_instance_data(self, key: str, value: Any) -> None:
        """Set data for current instance (single instance only)."""
        self.current_instance.data[key] = value

    def set_instances_data(self, key: str, value: Any) -> None:
        """Set data for all instances for batch step."""
        if not self.current_step.is_batch:
            raise ValueError(f"Step '{self.current_step.name}' is not a batch step, use set_instance_data()")
        for inst in self._instances:
            inst.data[key] = value

    def get_instance_data(self, key: str, default = None) -> Any:
        return self.current_instance.data.get(key, default)

    def get_instances_data(self, key: str, default = None) -> Any:
        return [inst.data.get(key, default) for inst in self._instances]

    def set_session_data(self, key: str, value: Any) -> None:
        """Set global session context data."""
        self.session_data[key] = value

    def get_session_data(self, key: str, default: Any = None) -> Any:
        return self.session_data.get(key, default)

    def set_step_value(self, step: Step, **kwargs):
        self.step_state[step.key].update(**kwargs)

    def get_step_value(self, step: Step, key: str, default = None) -> Any:
        return self.step_state[step.key].get(key, default)

    # paths

    def get_evaluation_root(self):
        return self.session.tempdir / f"{self.current_step.order}-{self.current_step.id}"

    def get_step_output(self, instance_name: str, step_name: str) -> Any:
        target_inst = self._session.get_instance_by_name(instance_name)
        if not target_inst:
             raise ValueError(f"Instance '{instance_name}' not found")
        return '/path' # TODO
        # We need to find the block for this step in the target instance
        target_blocks = self._blocks_map.get(target_inst.id, [])
        found_block = step = None
        for b in target_blocks:
            s = b.find_step(step_name)
            if s:
                found_block, step = b, s
                break
        
        if not found_block:
             raise ValueError(f"Step '{step_name}' not found in instance '{instance_name}' blocks")
        status = self.get_step_status(step)
        key = f"{target_inst.name}:{found_block.name}:{step_name}"
        if status != StepStatus.SUCCESS:
             raise DependencyError(f"Dependency '{key}' is not ready (status={status})")
        
        return self.step_state[step.key].get('steps_output')

    def set_step_output(self, data: Any):
        """Save output for current step(s)."""
        self.step_state[self.current_step.key]['steps_output'] = data

    @property
    def output_dir(self) -> Path:
        if self._step.is_batch:
             raise NotImplementedError("output_dir property not supported for batch context.")
        return self.get_output_dir(self.current_instance)

    def get_output_dir(self, instance: PublishInstance) -> Path:
        path = self._get_step_path(instance, self.current_block, self.current_step) / "output"
        if not path.exists():
            path.mkdir(parents=True, exist_ok=True)
        return path

    def _get_step_path(self, instance: PublishInstance, block: Block, step: Step) -> Path:
        root = Path(self._session.get_session_dir())
        return root / instance.id / step.name

    # state

    def mark_step_success(self, step: Step):
        self.step_state[step.key]['status'] = StepStatus.SUCCESS
        self.step_state[step.key]['done_timestamp'] = datetime.now().timestamp()
        emit('pipe.publish.step_status_changed', {'context': self})

    def mark_step_failed(self, step: Step, error: str, traceback_str: str):
        self.step_state[step.key].update({
            "status": StepStatus.FAILED,
            "error": str(error),
            "traceback": traceback_str,
            "error_timestamp": datetime.now().timestamp(),
        })
        emit('pipe.publish.step_status_changed', {'context': self})

    def mark_step_suspended(self, step: Step):
        self.step_state[step.key].get('status', StepStatus.SUSPENDED)
        emit('pipe.publish.step_status_changed', {'context': self})

    def mart_step_running(self, step: Step):
        self.step_state[step.key].update({'status': StepStatus.RUNNING})
        emit('pipe.publish.step_status_changed', {'context': self})

    def get_step_status(self, step: Step) -> StepStatus:
        return self.step_state[step.key].get('status', StepStatus.PENDING)

    def is_step_success(self, step: Step) -> bool:
        return self.step_state[step.key].get('status') == StepStatus.SUCCESS

    def reset(self):
        keys_to_delete = ('status',)
        for step_key in self.step_state:
            for key in keys_to_delete:
                self.step_state[step_key].pop(key, None)

    @property
    def step_state(self):
        return self.session.data['publish_state']

    def dump(self):
        return self.session.dump()

    def load(self):
        """Restore state from session dump."""
        self.session.data.setdefault('publish_state', defaultdict(dict))
