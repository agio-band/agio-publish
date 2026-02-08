from agio.core import chips
from agio_publish.engine.base_step_executor import BaseStepExecutor
from agio_publish.engine.context import ExecutionContext


@chips.register(collection_name='publish_steps')
class CreatePublishPathStep(BaseStepExecutor):
    name = "create_publish_path"

    def execute(self, **kwargs) -> None:
        # TODO: solve path from template + context
        self.context.set_instance_data('publish_path', '/path/to/save')
