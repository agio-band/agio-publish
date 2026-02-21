from agio.core import chips
from agio_publish.engine.base_step_executor import SessionStepBase
from agio_publish.engine.context import ExecutionContext


@chips.register(collection_name='publish_steps')
class NotifyStep(SessionStepBase):
    name = "notify"

    def execute(self, **kwargs) -> None:
        self.logger.info("Executing notify step...")

