import logging

from agio.core import chips
from agio_publish.engine.base_step_executor import BaseStepExecutor
from agio_publish.exceptions import PublishProcessingError


logger = logging.getLogger(__name__)

@chips.register(collection_name='publish_steps')
class ValidateWorkfileStep(BaseStepExecutor):
    name = "validate_workfile"

    def execute(self, **kwargs) -> None:
        """
        Validate workfile before export
        - is single only path
        - is saved (for DCC)
        """
        src = self.context.current_instance.sources
        if len(src) != 1:
            raise PublishProcessingError('Multiple sources for workfile')
        logger.info(f'Workfile to export: {src[0]}')



