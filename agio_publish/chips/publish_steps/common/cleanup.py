from agio.core import chips
from agio_publish.engine.base_step_executor import InstanceStepBase


@chips.register(collection_name='publish_steps')
class CleanupStep(InstanceStepBase):
    name = "cleanup"

    def execute(self, **kwargs) -> None:
        self.logger.info("Executing cleanup step...")

