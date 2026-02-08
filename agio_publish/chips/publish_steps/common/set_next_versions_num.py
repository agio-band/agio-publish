import logging

from agio.core import chips
from agio_pipe.entities.version import AVersion
from agio_publish.engine.base_step_executor import BaseStepExecutor

logger = logging.getLogger(__name__)


@chips.register(collection_name='publish_steps')
class CreateNextVersionsStep(BaseStepExecutor):
    name = "set_next_versions_num"
    batch = True
    strict = True

    def execute(self, **kwargs) -> None:
        align = self.settings.get('agio_pipe.align_product_versions', False)
        for task, instances in self.map_instances_by_tasks().items():
            versions = []
            for inst in instances:
                next_v = AVersion.get_next_version_number(inst.product.id)
                if not align:
                    inst.data['version'] = next_v
                else:
                    versions.append(next_v)
            if align:
                for inst in instances:
                    inst.data['version'] = max(versions)
