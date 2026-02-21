import logging

from agio.core import chips
from agio_publish.engine.base_step_executor import InstanceStepBase


logger = logging.getLogger(__name__)

@chips.register(collection_name='publish_steps')
class ImportOutputsStep(InstanceStepBase):
    name = "import_outputs"

    def execute(self, **kwargs) -> None:
        pass


