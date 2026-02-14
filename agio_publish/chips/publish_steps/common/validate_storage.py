from agio.core import chips
from agio_publish.engine.base_step_executor import BatchStepBase
from agio_publish.engine.context import ExecutionContext


@chips.register(collection_name='publish_steps')
class ValidateStorageAccessStep(BatchStepBase):
    name = "validate_storage_access"
    batch = True

    def execute(self, **kwargs) -> None:
        pass


@chips.register(collection_name='publish_steps')
class ValidateStorageSpaceStep(BatchStepBase):
    name = "validate_storage_free_space"
    batch = True

    def execute(self, **kwargs) -> None:
        pass


