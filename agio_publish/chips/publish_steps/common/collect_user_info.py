from agio.core import chips
from agio_publish.engine.base_step_executor import SessionStepBase
from agio_publish.lib.collect_info import collect_user_info


@chips.register(collection_name='publish_steps')
class CollectUserInfoStep(SessionStepBase):
    name = "collect_user_info"

    def execute(self, **kwargs) -> None:
        self.context.set_session_data('user', collect_user_info())


