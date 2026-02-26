import logging
from collections import defaultdict

from agio.core import chips
from agio_pipe.entities.version import AVersion
from agio_pipe.publish.instance import PublishInstance
from agio_publish.engine.base_step_executor import SessionStepBase

logger = logging.getLogger(__name__)


@chips.register(collection_name='publish_steps')
class GetNextVersionsStep(SessionStepBase):
    name = "get_next_versions_num"

    def execute(self, **kwargs) -> None:
        align = self.settings.get('agio_pipe.align_product_versions', False)
        for task, instances in self.map_instances_by_tasks().items():
            versions = []
            for inst in instances:
                inst: PublishInstance
                next_v = AVersion.get_next_version_number(inst.product.id)
                if not align:
                    inst.set_version(next_v)
                    self.logger.info(f'Set instance version {inst.name}: v{next_v}')
                else:
                    versions.append(next_v)
            if align:
                max_version = max(versions)
                self.logger.info(f'Set all instances version: v{max_version}')
                for inst in instances:
                    inst.set_version(max_version)
