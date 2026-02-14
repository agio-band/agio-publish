from __future__ import annotations

import traceback
from collections import defaultdict
from datetime import datetime
from pathlib import Path
from typing import Any

from agio.core.events import emit
from agio_pipe.entities.version import AVersion
from agio_pipe.publish.instance import PublishInstance
from agio_pipe.publish.publish_session import PublishSession as Session
from .block import Block
from .step import Step, StepStatus
from ..exceptions import DependencyError, RunnerSuspendedError


class ExecutionContext:
    def __init__(
        self, 
        session: Session,
        blocks_map: dict[str, list[Block]]
    ):
        self._session = session
        self._blocks_map = blocks_map
        self._instances = None
        self._step = None
        self._block = None
        self.session.data.setdefault('publish_state', defaultdict(dict))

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
        return {k: v for k, v in self.current_instance.data.items() if not k.startswith('_')}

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
        return {inst: inst.data.get(key, default) for inst in self._instances}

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

    def set_instance_outputs(self, output_data: list[str|Path], append: bool = False):
        if self.current_step.is_batch:
            raise Exception('Batch step cant add output data')
        save_data = []
        for path in output_data:
            path = Path(path)
            if path.is_absolute():
                if not path.is_relative_to(self.session.tempdir):
                    raise ValueError('Output path bust be contain inside session tempdir')
            elif not self.session.tempdir.joinpath(path).is_file():
                raise OSError(f'File not exists or is not a file {path}')
            save_data.append(path)
        output_list = self.current_instance.get_value('_outputs', [])
        for item in output_list:
            if item['step_id'] == self.current_step.id:
                if append:
                    item['data'].extend(save_data)
                else:
                    item['data'] = save_data
                break
        else:
            output_list.append({
                'step_name': self.current_step.name,
                'step_id': self.current_step.id,
                'data': save_data
            })
        self.current_instance.set_value('_outputs', output_list)

    def get_instance_outputs(self, instance: PublishInstance = None, step: Step = None) -> list[str]|None:
        instance = instance or self.current_instance
        for inst in self._instances:
            if inst.id == instance.id:
                output_list = inst.get_value('_outputs', [])
                for item in reversed(output_list):
                    if step:
                        if item['step_id'] == step.id:
                            return [self.session.tempdir / path for path in item['data']]
                    else:
                        return [self.session.tempdir / path for path in item['data']]
        return None

    # @property
    # def output_dir(self) -> Path:
    #     if self._step.is_batch:
    #          raise NotImplementedError("output_dir property not supported for batch context.")
    #     return self.get_output_dir(self.current_instance)
    #
    # def get_output_dir(self, instance: PublishInstance) -> Path:
    #     path = self._get_step_path(instance, self.current_block, self.current_step) / "output"
    #     if not path.exists():
    #         path.mkdir(parents=True, exist_ok=True)
    #     return path
    #
    # def _get_step_path(self, instance: PublishInstance, block: Block, step: Step) -> Path:
    #     root = Path(self._session.get_session_dir())
    #     return root / instance.id / step.name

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

