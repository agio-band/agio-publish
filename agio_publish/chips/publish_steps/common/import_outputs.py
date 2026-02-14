import logging

from agio.core import chips
from agio_publish.engine.base_step_executor import SingleStepBase


logger = logging.getLogger(__name__)

@chips.register(collection_name='publish_steps')
class ImportOutputsStep(SingleStepBase):
    name = "import_outputs"

    def execute(self, **kwargs) -> None:
        pass


