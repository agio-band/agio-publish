import logging

from agio.core import chips
from agio.core.events import emit
from agio_pipe.entities.version import AVersion
from agio_pipe.publish.instance import PublishInstance
from agio_pipe.publish.tools.create_version import create_product_version
from agio_publish.engine.base_step_executor import SessionStepBase
from agio_publish.engine.exceptions import PublishProcessingError

logger = logging.getLogger(__name__)


@chips.register(collection_name='publish_steps')
class CreateVersions(SessionStepBase):
    name = "create_versions"

    def execute(self, **kwargs) -> None:
        created: list[tuple[AVersion, PublishInstance]] = []
        for instance in self.context.instances:
            if not instance.get_value('product_outputs'):
                raise PublishProcessingError(f'Instance has no product outputs {instance}')
        try:
            for instance in self.context.instances:

                version, files = create_product_version(
                    product_id=instance.product.id,
                    task_id=instance.task.id,
                    version=instance.version,
                    project_files=instance.get_value('product_outputs'),
                )
                instance.set_results(version, files)
                created.append((version, instance))
        except Exception:
            self.logger.error('Failed to create new version. Early created versions in current session will be deleted.')
            for vers in created:
                vers.delete()
            raise
        for vers, inst in created:
            emit('pipe.publish.version_created', {
                'version': vers,
                'instance': inst,
                'context': self.context,
            })


