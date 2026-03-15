from agio.core import chips
from agio_pipe.publish.tools.collect_info import collect_host_info
from agio_publish.engine.base_step_executor import SessionStepBase


@chips.register(collection_name='publish_steps')
class CollectHostInfoStep(SessionStepBase):
    name = "collect_host_info"

    def execute(self, **kwargs) -> None:
        self.context.set_session_data('host', collect_host_info())
