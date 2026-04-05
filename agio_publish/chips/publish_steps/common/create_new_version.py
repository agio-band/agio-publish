import logging

from agio.core import chips
from agio.core.events import emit
from agio_publish.engine.base_step_executor import SessionStepBase

logger = logging.getLogger(__name__)


@chips.register(collection_name='publish_steps')
class CreateVersions(SessionStepBase):
    name = "create_versions"

    def execute(self, **kwargs) -> None:
        # Required event for create versions in DB!!!
        event = emit('pipe.publish.product_outputs_created', {'instances': self.context.instances})
        # versions = event.payload['versions']
