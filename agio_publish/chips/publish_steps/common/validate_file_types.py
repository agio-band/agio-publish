import logging

from agio.core import chips
from agio_publish.engine.base_step_executor import BaseStepExecutor
from agio_publish import exceptions as ex


logger = logging.getLogger(__name__)

@chips.register(collection_name='publish_steps')
class ValidateFileTypesStep(BaseStepExecutor):
    name = "validate_file_types"

    def execute(self, **kwargs) -> None:
        src = self.context.current_instance.sources
        self.logger.debug(f"Source items count: {len(src)} ({src})")
        for ftype in self.options.get("file_types", ()):
            pass
        for mtype in self.options.get("file_mimetypes", ()):
            pass
