import logging

from agio.core import chips
from agio_publish.engine.base_step_executor import BaseStepExecutor
from agio_publish.exceptions import PublishProcessingError


logger = logging.getLogger(__name__)

@chips.register(collection_name='publish_steps')
class SaveWorkfileStep(BaseStepExecutor):
    name = "save_workfile"

    def execute(self, **kwargs) -> None:
        src_file = self.context.current_instance.sources[0]
        output_path = self.context.get_instance_data('publish_path')
        logger.info(f'Save Workfile: {src_file} > {output_path}')



