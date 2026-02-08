from agio.core import chips
from agio_publish.engine.base_step_executor import BaseStepExecutor
from agio_publish.engine.context import ExecutionContext


@chips.register(collection_name='publish_steps')
class PublishReportStep(BaseStepExecutor):
    name = "report"
    batch = True

    def execute(self, **kwargs) -> None:
        self.logger.info("Executing report step...")

