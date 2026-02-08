from agio.core import chips
from agio_publish.engine.base_step_executor import BaseStepExecutor
from agio_publish.engine.context import ExecutionContext


@chips.register(collection_name='publish_steps')
class ValidateStorageAccessStep(BaseStepExecutor):
    name = "validate_storage_access"
    batch = True

    def execute(self, **kwargs) -> None:
        pass


@chips.register(collection_name='publish_steps')
class ValidateStorageSpaceStep(BaseStepExecutor):
    name = "validate_storage_free_space"
    batch = True

    def execute(self, **kwargs) -> None:
        pass


