from agio.core import chips
from agio_publish.engine.base_step_executor import SingleStepBase


@chips.register(collection_name='publish_steps')
class CleanupStep(SingleStepBase):
    name = "cleanup"

    def execute(self, **kwargs) -> None:
        self.logger.info("Executing cleanup step...")

