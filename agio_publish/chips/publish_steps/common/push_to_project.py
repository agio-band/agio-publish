import logging
import shutil
from pathlib import Path

from agio.core import chips
from agio.core.entities.project import AProject
from agio_pipe.schemas.version import PublishedFileFull
from agio_publish.engine.base_step_executor import InstanceStepBase
from agio_publish.exceptions import PublishProcessingError

logger = logging.getLogger(__name__)


@chips.register(collection_name='publish_steps')
class PushToProjectStep(InstanceStepBase):
    name = "push_to_project"

    def execute(self, **kwargs) -> None:
        solved_paths = self.context.get_instance_data('solved_publish_path')
        if not solved_paths:
            raise PublishProcessingError('Publish path not defined')
        outputs = []
        project: AProject = self.context.get_instance_data('project')
        roots = project.get_roots()
        projects_root = roots['projects']
        for solved in solved_paths:
            src = Path(solved['input_file'])
            dst = Path(solved['output_file'])
            full_dest = Path(projects_root) / dst
            full_dest.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy(src, full_dest)
            self.logger.info('File copied %s to %s', src.name, full_dest)
            outputs.append(PublishedFileFull(
                orig_path=src.as_posix(),
                publish_path=dst.as_posix(),
            ))
        print('🟢 SET INSTANCE OUTPUT', self.context.current_instance, outputs)
        self.context.set_instance_data('product_outputs', outputs)

