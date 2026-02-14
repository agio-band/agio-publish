import logging

from agio.core import chips
from agio.core.events import emit
from agio_pipe.entities.version import AVersion
from agio_publish.engine.base_step_executor import BatchStepBase
from agio_publish.lib.create_version import create_product_version

logger = logging.getLogger(__name__)


@chips.register(collection_name='publish_steps')
class CreateVersions(BatchStepBase):
    name = "create_versions"

    def execute(self, **kwargs) -> None:
        created: list[AVersion] = []
        try:
            for instance in self.context.instances:
                version = create_product_version(instance)
                emit('pipe.publish.version_created', {'version': version})
                created.append(version)
        except Exception:
            self.logger.error('Failed to create new version. Early created versions in current session will be deleted.')
            for vers in created:
                vers.delete()
            raise
        self.context.set_instance_data('created_versions', created)
