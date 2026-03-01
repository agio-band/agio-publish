from __future__ import annotations

import traceback
from collections import defaultdict
from datetime import datetime
from pathlib import Path
from typing import Any, Union

from agio.core.events import emit
from agio_pipe.entities.version import AVersion
from agio_pipe.publish import instance as inst
from agio_pipe.publish.publish_session import PublishSession
from .block import Block
from .exceptions import RunnerSuspendedError, StepNotFoundError
from .step import Step, StepStatus
from .utils import StepOutput


class ExecutionContext:
    """
    Execution context for publish engine

    - current execution state (block, step, instances)
    - session and instance data
    - step outputs and results
    - step status tracking
    """

    def __init__(self, session: PublishSession, blocks_map: dict[str, list[Block]]):
        self._session = session
        self._blocks_map = blocks_map
        self._instances: list[inst.PublishInstance] | None = None
        self._step: Step | None = None
        self._block: Block | None = None
        # initial data
        self.session.data.setdefault('publish_state', defaultdict(dict))
        self.set_session_data('date', datetime.now().date())
        self.set_session_data('time', datetime.now().time())

    def __str__(self):
        if self._block and self._step:
            return f"(Block={self._block.name}, Step={self._step.name})"
        return "not initialized"

    def __repr__(self):
        return f"<{self.__class__.__name__} {str(self)}>"

    def __call__(
            self,
            instances: list[inst.PublishInstance],
            block: Block,
            step: Step
    ) -> ExecutionContext:
        self._instances = instances
        self._block = block
        self._step = step
        return self

    def __clear_objects(self):
        self._instances = None
        self._block = None
        self._step = None

    def __enter__(self):
        """Enter execution context"""
        emit('pipe.publish.step_execute_begin', {'context': self})

    def __exit__(self, exc_type, exc_val, exc_tb):
        if isinstance(exc_val, RunnerSuspendedError):
            self.mark_step_suspended(self.current_step)
            return_value = False
        elif exc_type is None:
            self.mark_step_success(self.current_step)
            return_value = True
        else:
            self.mark_step_failed(
                self.current_step,
                str(exc_val),
                traceback.format_exc()
            )
            return_value = False

        self.dump()
        self.__clear_objects()
        return return_value

    @property
    def session(self) -> PublishSession:
        return self._session

    @property
    def settings(self):
        return self.session.settings

    @property
    def current_block(self) -> Block:
        return self._block

    @property
    def current_step(self) -> Step:
        return self._step

    @property
    def instances(self) -> list[inst.PublishInstance]:
        return self._instances

    @property
    def current_instance(self) -> inst.PublishInstance:
        if self.current_step.is_session_step:
            raise ValueError(
                "Current step is a session step, there is no single current instance. "
                "Use 'instances' property to iterate over all instances."
            )
        # Use explicitly set current_instance if available, otherwise use first in instances list
        if hasattr(self, '_current_instance') and self._current_instance:
            return self._current_instance
        return self._instances[0]

    @property
    def session_data(self) -> dict:
        return self._session.data.get('context', {})

    @property
    def current_instance_data(self) -> dict:
        return {
            k: v for k, v in self.current_instance.data.items()
            if not k.startswith('_')
        }

    def set_session_data(self, key: str, value: Any) -> None:
        self._session.set_value(key, value)

    def get_session_data(self, key: str, default: Any = None) -> Any:
        return self._session.get_value(key, default)

    def set_instance_data(self, key: str, value: Any) -> None:
        self.current_instance.data[key] = value

    def set_instances_data(self, key: str, value: Any) -> None:
        if not self.current_step.is_session_step:
            raise ValueError(
                f"Step '{self.current_step.name}' is not a session step. "
                "Use set_instance_data()"
            )
        for inst_ in self._instances:
            inst_.data[key] = value

    def get_instance_data(self, key: str, default=None) -> Any:
        return self.current_instance.data.get(key, default)

    def get_instances_data(self, key: str, default=None) -> dict:
        return {
            _inst: _inst.data.get(key, default)
            for _inst in self._instances
        }

    def set_step_value(self, step: Step, **kwargs) -> None:
        self.step_state[step.key].update(**kwargs)

    def get_step_value(self, step: Step, key: str, default=None) -> Any:
        return self.step_state[step.key].get(key, default)

    def set_step_output(
            self,
            output_files: Union[str, Path, list[str | Path]],
            append: bool = False,
            tags: Union[list[str]|str] = None
    ) -> None:
        """
        Set instance output files for the current step. It is intermediate results
        """
        if self.current_step.is_session_step:
            raise Exception('Session step cannot add instance outputs individually')
        if isinstance(output_files, str|Path):
            output_files = [output_files]
        save_data = []
        for path in output_files:
            path = Path(path)
            if path.is_absolute():
                if not path.is_relative_to(self.session.tempdir):
                    raise ValueError('Output path must be inside session tempdir')
            elif not self.session.tempdir.joinpath(path).is_file():
                raise OSError(f'File not exists or is not a file: {path}')
            save_data.append(path)

        if tags and isinstance(tags, str):
            tags = [tags]

        output_list = self.current_instance.get_value('_outputs', [])
        for item in output_list:
            item: StepOutput
            if item.step_id == self.current_step.id:
                if append:
                    item.data.extend(save_data)
                    item.tags.extend(tags)
                else:
                    item.data = save_data
                    item.tags = tags
                break
        else:
            output = StepOutput(
                step_name=self.current_step.name,
                step_id=self.current_step.id,
                data=save_data,
                tags=tags
            )
            output_list.append(output)
        self.current_instance.set_value('_outputs', output_list)

    def get_instance_output(
            self,
            instance: inst.PublishInstance = None,
            tags: list[str] = None,
            get_all: bool = False
    ) -> list[StepOutput] | None:
        """
        Get output files for an instance
        """
        results = []

        def _find_output_for_instance(_inst, _tags):
            output_list = inst_.get_value('_outputs', ())
            found = []
            for item in reversed(output_list):
                if not tags:
                    found.append(item)
                if set(tags).intersection(item.tags):
                    found.append(item)
            return found or None

        for inst_ in self._instances:
            if instance and inst_.id != instance.id:
                continue
            data_list = _find_output_for_instance(inst_, tags)
            if data_list is None:
                continue
            results.extend(data_list)
            if not get_all:
                results = results[:1]
                break
            # output_list = inst_.get_value('_outputs', ())
            #
            # for item in reversed(output_list):
            #     if not tags:
            #         results.append(item)
            #         return item
            #     if set(tags).intersection(item.get('tags', [])):
            #         return item
        if not results:
            raise StepNotFoundError(f'Cant found output with tags {tags}')
        return results

    def get_instance_result(
            self,
            instance: inst.PublishInstance = None
    ) -> AVersion:
        instance = instance or self.current_instance
        return instance.get_results()

    def collect_results(self) -> list[AVersion]:
        result = []
        for inst_ in self.instances:
            result.append({
                'instance': inst_,
                **inst_.get_results()
            })
        return result

    def collect_context(self) -> dict:
        if self.current_step.is_session_step:
            return {}
        ctx = {
            **self.session_data,
            **self.current_instance_data,
            'version': self.current_instance.version
        }
        return ctx

    def _get_instance_block(self, instance: inst.PublishInstance, block_name: str = None) -> Block | None:
        block_name = block_name or (self._block.name if self._block else None)
        if not block_name:
            return None
        blocks = self._blocks_map.get(block_name, [])
        for block in blocks:
            if block.instance and block.instance.id == instance.id:
                return block
        return None

    def get_instance_options(
            self,
            instance: inst.PublishInstance,
            step_name: str,
            block_name: str = None
    ) -> dict | None:
        block = self._get_instance_block(instance, block_name)
        if not block:
            return None
        for step in block.steps:
            if step.name == step_name:
                return step.options
        return None

    def get_all_instance_options(
            self,
            step_name: str
    ) -> dict[inst.PublishInstance, dict]:
        result = {}
        for inst_ in self._instances:
            options = self.get_instance_options(inst_, step_name)
            if options:
                result[inst_] = options
        return result

    # ==================== Step Status Management ====================

    def mark_step_success(self, step: Step) -> None:
        """Mark a step as successfully completed."""
        self.step_state[step.key]['status'] = StepStatus.SUCCESS
        self.step_state[step.key]['done_timestamp'] = datetime.now().timestamp()
        emit('pipe.publish.step_status_changed', {'context': self})

    def mark_step_failed(
            self,
            step: Step,
            error: str,
            traceback_str: str
    ) -> None:
        self.step_state[step.key].update({
            "status": StepStatus.FAILED,
            "error": str(error),
            "traceback": traceback_str,
            "error_timestamp": datetime.now().timestamp(),
        })
        emit('pipe.publish.step_status_changed', {'context': self})

    def mark_step_suspended(self, step: Step) -> None:
        self.step_state[step.key]['status'] = StepStatus.SUSPENDED
        emit('pipe.publish.step_status_changed', {'context': self})

    def mark_step_running(self, step: Step) -> None:
        self.step_state[step.key].update({'status': StepStatus.RUNNING})
        emit('pipe.publish.step_status_changed', {'context': self})

    def _get_step_key(self, step: Step) -> str:
        if step.order is not None and step.order > 0:
            try:
                return step.key
            except ValueError:
                pass
        return f"step:{step.id}"

    def get_step_status(self, step: Step) -> StepStatus:
        return self.step_state[self._get_step_key(step)].get('status', StepStatus.PENDING)

    def is_step_success(self, step: Step) -> bool:
        return self.step_state[self._get_step_key(step)].get('status') == StepStatus.SUCCESS

    def reset(self) -> None:
        keys_to_delete = ('status',)
        for step_key in self.step_state:
            for key in keys_to_delete:
                self.step_state[step_key].pop(key, None)

    @property
    def step_state(self) -> dict:
        return self.session.data['publish_state']

    def dump(self) -> None:
        return self.session.dump()


