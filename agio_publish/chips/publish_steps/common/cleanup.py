from agio.core import chips
from agio_publish.engine.base_step_executor import BaseStepExecutor
from agio_publish.engine.context import ExecutionContext


@chips.register(collection_name='publish_steps')
class CleanupStep(BaseStepExecutor):
    name = "cleanup"

    def execute(self, **kwargs) -> None:
        self.logger.info("Executing cleanup step...")

