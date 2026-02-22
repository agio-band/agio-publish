"""
Execution context for engine2.

Manages state during execution including:
- Current block, step, and instances
- Step outputs and results
- Step status tracking
"""
from __future__ import annotations

import traceback
from collections import defaultdict
from datetime import datetime
from pathlib import Path
from typing import Any, Union

from agio.core.events import emit
from agio_pipe.entities.version import AVersion
from agio_pipe.publish.instance import PublishInstance
from agio_pipe.publish.publish_session import PublishSession

from .block import Block
from .step import Step, StepStatus


class ExecutionContext:
    """
    Execution context for engine2.

    Provides access to:
    - Current execution state (block, step, instances)
    - Session and instance data
    - Step outputs and results
    - Step status tracking
    """

    def __init__(self, session: PublishSession, blocks_map: dict[str, list[Block]]):
        self._session = session
        self._blocks_map = blocks_map
        self._instances: list[PublishInstance] | None = None
        self._step: Step | None = None
        self._block: Block | None = None
        self.session.data.setdefault('publish_state', defaultdict(dict))

    def __str__(self):
        if self._block and self._step:
            return f"B:{self._block.name}/S:{self._step.name}"
        return "<ExecutionContext2: not initialized>"

    def __repr__(self):
        return f"<{self.__class__.__name__} {str(self)}>"

    def __call__(
            self,
            instances: list[PublishInstance],
            block: Block,
            step: Step
    ) -> ExecutionContext:
        """Set the current execution context."""
        self._instances = instances
        self._block = block
        self._step = step
        return self

    def __clear_objects(self):
        """Clear current execution objects."""
        self._instances = None
        self._block = None
        self._step = None

    def __enter__(self):
        """Enter execution context."""
        emit('pipe.publish.step_execute_begin', {'context': self})

    def __exit__(self, exc_type, exc_val, exc_tb):
        """Exit execution context and update step status."""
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

    # ==================== Identity Properties ====================

    @property
    def session(self) -> PublishSession:
        """Get the publish session."""
        return self._session

    @property
    def settings(self):
        """Get session settings."""
        return self.session.settings

    @property
    def current_block(self) -> Block:
        """Get the current block."""
        return self._block

    @property
    def current_step(self) -> Step:
        """Get the current step."""
        return self._step

    @property
    def instances(self) -> list[PublishInstance]:
        """Get list of instances for current execution."""
        return self._instances

    @property
    def current_instance(self) -> PublishInstance:
        """
        Get the current instance (for instance steps only).
        Raises error for session steps.
        """
        if self.current_step.is_session_step:
            raise ValueError(
                "Current step is a session step, there is no single current instance. "
                "Use 'instances' property to iterate over all instances."
            )
        return self._instances[0]

    # ==================== Context Data Access ====================

    @property
    def session_data(self) -> dict:
        """Read/Write access to global session context."""
        return self._session.data.get('context', {})

    @property
    def current_instance_data(self) -> dict:
        """Read/Write access to current instance data (instance steps only)."""
        return {
            k: v for k, v in self.current_instance.data.items()
            if not k.startswith('_')
        }

    def set_instance_data(self, key: str, value: Any) -> None:
        """Set data for current instance (instance steps only)."""
        self.current_instance.data[key] = value

    def set_instances_data(self, key: str, value: Any) -> None:
        """Set data for all instances (session steps)."""
        if not self.current_step.is_session_step:
            raise ValueError(
                f"Step '{self.current_step.name}' is not a session step. "
                "Use set_instance_data()"
            )
        for inst in self._instances:
            inst.data[key] = value

    def get_instance_data(self, key: str, default=None) -> Any:
        """Get data for current instance."""
        return self.current_instance.data.get(key, default)

    def get_instances_data(self, key: str, default=None) -> dict:
        """Get data for all instances."""
        return {
            inst: inst.data.get(key, default)
            for inst in self._instances
        }

    def set_session_data(self, key: str, value: Any) -> None:
        """Set global session context data."""
        self.session_data[key] = value

    def get_session_data(self, key: str, default: Any = None) -> Any:
        """Get global session context data."""
        return self.session_data.get(key, default)

    def set_step_value(self, step: Step, **kwargs) -> None:
        """Set values for a step."""
        self.step_state[step.key].update(**kwargs)

    def get_step_value(self, step: Step, key: str, default=None) -> Any:
        """Get a value for a step."""
        return self.step_state[step.key].get(key, default)

    # ==================== Paths and Outputs ====================

    def set_instance_outputs(
            self,
            output_data: list[str | Path],
            append: bool = False,
            labels: Union[list[str]|str] = None
    ) -> None:
        """
        Set output files for the current step.
        """
        if self.current_step.is_session_step:
            raise Exception('Session step cannot add instance outputs individually')

        save_data = []
        for path in output_data:
            path = Path(path)
            if path.is_absolute():
                if not path.is_relative_to(self.session.tempdir):
                    raise ValueError('Output path must be inside session tempdir')
            elif not self.session.tempdir.joinpath(path).is_file():
                raise OSError(f'File not exists or is not a file: {path}')
            save_data.append(path)

        if labels:
            if isinstance(labels, str):
                labels = [labels]

        output_list = self.current_instance.get_value('_outputs', [])
        for item in output_list:
            if item['step_id'] == self.current_step.id:
                if append:
                    item['data'].extend(save_data)
                    item.setdefault('labels', [])
                    item['labels'].extend(labels)
                else:
                    item['data'] = save_data
                    item['labels'] = labels
                break
        else:
            output_list.append({
                'step_name': self.current_step.name,
                'step_id': self.current_step.id,
                'data': save_data,
                'labels': labels
            })

        self.current_instance.set_value('_outputs', output_list)

    def get_instance_outputs(
            self,
            instance: PublishInstance = None,
            step: Step = None,
            label: str = None
    ) -> list[Path] | None:
        """
        Get output files for an instance. Latest, by step or by label.
        """
        if step and label:
            raise ValueError("Cannot specify both 'step' and 'label' arguments. Use one or the other.")

        instance = instance or self.current_instance

        for inst in self._instances:
            if inst.id == instance.id:
                output_list = inst.get_value('_outputs', [])
                for item in reversed(output_list):
                    if step:
                        if item['step_id'] == step.id:
                            return item['data']
                            # [
                            #     self.session.tempdir / path
                            #     for path in item['data']
                            # ]
                    elif label:
                        if label in item.get('labels', []):
                            return item['data']
                            #     [
                            #     self.session.tempdir / path
                            #     for path in item['data']
                            # ]
                    else:
                        return item['data']
                        #     [
                        #     self.session.tempdir / path
                        #     for path in item['data']
                        # ]
        return None

    def get_outputs_by_instance_and_label(
            self,
            instance_name: str,
            label: str
    ) -> list[Path] | None:
        """
        Get output files from a specific instance by label.
        
        This is useful for steps that need to access outputs from another
        instance based on a label (e.g., thumbnail depending on review's
        review_raw_images label).
        
        Args:
            instance_name: Name of the instance to get outputs from
            label: Label to search for in the instance's outputs
            
        Returns:
            List of Path objects for the output files, or None if not found
        """
        # Find the instance by name (case-insensitive)
        target_instance = None
        for inst in self.session.iter_instances():
            if inst.name.lower() == instance_name.lower():
                target_instance = inst
                break
        
        if not target_instance:
            return None
        
        output_list = target_instance.get_value('_outputs', [])
        for item in reversed(output_list):
            if label in item.get('labels', []):
                return item['data']
        
        return None

    def get_instance_result(
            self,
            instance: PublishInstance = None
    ) -> AVersion:
        """Get the result version for an instance."""
        instance = instance or self.current_instance
        return instance.get_results()

    def collect_results(self) -> list[dict]:
        """Collect results from all instances."""
        result = []
        for inst in self.instances:
            result.append({
                'instance': inst,
                **inst.get_results()
            })
        return result

    # ==================== Instance Options Management ====================

    def _get_instance_block(self, instance: PublishInstance, block_name: str = None) -> Block | None:
        """
        Get the block for a specific instance.

        Args:
            instance: Instance to get block for
            block_name: Block name to find (defaults to current block)

        Returns:
            Block for the instance, or None if not found
        """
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
            instance: PublishInstance,
            step_name: str,
            block_name: str = None
    ) -> dict | None:
        """
        Get options for a specific step of an instance.

        This is useful for session steps that need to access instance-specific
        configuration options.

        Args:
            instance: Instance to get options for
            step_name: Name of the step to get options for
            block_name: Block name to search in (defaults to current block)

        Returns:
            Options dict for the step, or None if step not found

        Example:
            # In a session step:
            for inst in self.context.instances:
                options = self.context.get_instance_options(inst, 'my_step')
                if options:
                    # Process instance-specific options
                    pass
        """
        block = self._get_instance_block(instance, block_name)
        if not block:
            return None

        # Search for the step in the instance's block
        # Note: there might be multiple steps with the same name
        # Return options from the first matching step
        for step in block.steps:
            if step.name == step_name:
                return step.options

        return None

    def get_all_instance_options(
            self,
            step_name: str
    ) -> dict[PublishInstance, dict]:
        """
        Get options for a specific step from all instances.

        Returns a mapping of instance -> options for the given step name.

        Args:
            step_name: Name of the step to get options for

        Returns:
            Dict mapping each instance to its options for the step

        Example:
            # In a session step:
            options_map = self.context.get_all_instance_options('my_step')
            for instance, options in options_map.items():
                # Process each instance's options
                pass
        """
        result = {}
        for inst in self._instances:
            options = self.get_instance_options(inst, step_name)
            if options:
                result[inst] = options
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
        """Mark a step as failed."""
        self.step_state[step.key].update({
            "status": StepStatus.FAILED,
            "error": str(error),
            "traceback": traceback_str,
            "error_timestamp": datetime.now().timestamp(),
        })
        emit('pipe.publish.step_status_changed', {'context': self})

    def mark_step_suspended(self, step: Step) -> None:
        """Mark a step as suspended."""
        self.step_state[step.key]['status'] = StepStatus.SUSPENDED
        emit('pipe.publish.step_status_changed', {'context': self})

    def mark_step_running(self, step: Step) -> None:
        """Mark a step as running."""
        self.step_state[step.key].update({'status': StepStatus.RUNNING})
        emit('pipe.publish.step_status_changed', {'context': self})

    def get_step_status(self, step: Step) -> StepStatus:
        """Get the status of a step."""
        return self.step_state[step.key].get('status', StepStatus.PENDING)

    def is_step_success(self, step: Step) -> bool:
        """Check if a step completed successfully."""
        return self.step_state[step.key].get('status') == StepStatus.SUCCESS

    def reset(self) -> None:
        """Reset step statuses (for re-running)."""
        keys_to_delete = ('status',)
        for step_key in self.step_state:
            for key in keys_to_delete:
                self.step_state[step_key].pop(key, None)

    @property
    def step_state(self) -> dict:
        """Get the step state dictionary."""
        return self.session.data['publish_state']

    def dump(self) -> None:
        """Dump session state to disk."""
        return self.session.dump()


# Import at end to avoid circular dependency
from .exceptions import RunnerSuspendedError
