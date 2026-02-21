from agio.core import chips
from agio_publish.engine.base_step_executor import SessionStepBase
from agio_publish.lib.collect_info import collect_user_info


@chips.register(collection_name='publish_steps')
class CollectUserInfoStep(SessionStepBase):
    name = "collect_user_info"

    def execute(self, **kwargs) -> None:
        allowed_fields = {"id" , "email", "firstName", "lastName"}
        self.context.set_session_data(
            'user',
            {k: v for k, v in collect_user_info().items() if k in allowed_fields}
        )


