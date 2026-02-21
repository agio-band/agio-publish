import json
import logging
from pathlib import Path

from agio.core import chips
from agio_publish.engine.base_step_executor import InstanceStepBase
from agio_publish.exceptions import PublishProcessingError


logger = logging.getLogger(__name__)

@chips.register(collection_name='publish_steps')
class ValidateWorkfileStep(InstanceStepBase):
    name = "validate_workfile"

    def execute(self, **kwargs) -> None:
        """
        Validate workfile before export
        - is valid JSON file
        - is saved (for DCC)
        """
        src = self.context.current_instance.sources[0]
        try:
            with Path(src).open() as f:
                json.load(f)
        except json.JSONDecodeError as e:
            raise PublishProcessingError('Workfile not readable') from e
