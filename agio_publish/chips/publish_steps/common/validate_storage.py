from agio.core import chips
from agio_publish.engine.base_step_executor import SessionStepBase
from agio_publish.engine.context import ExecutionContext


@chips.register(collection_name='publish_steps')
class ValidateStorageAccessStep(SessionStepBase):
    name = "validate_storage_access"

    def execute(self, **kwargs) -> None:
        pass


@chips.register(collection_name='publish_steps')
class ValidateStorageSpaceStep(SessionStepBase):
    name = "validate_storage_free_space"

    def execute(self, **kwargs) -> None:
        pass


