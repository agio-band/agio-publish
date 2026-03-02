import logging
from pathlib import Path

from agio.core import chips
from agio_publish.engine.base_step_executor import InstanceStepBase
from agio_publish.exceptions import PublishProcessingError


logger = logging.getLogger(__name__)

@chips.register(collection_name='publish_steps')
class SaveWorkfileStep(InstanceStepBase):
    name = "save_workfile"

    def execute(self, **kwargs) -> None:
        src_file = self.get_instance_sources()[0]
        save_path = self.output_dir.joinpath('workfile.json')
        with save_path.open('w') as fp:
            fp.write('=== Example workfile ===')
        self.context.set_session_data('original_filename', Path(src_file).name)
        self.set_output(save_path.as_posix())
        logger.info(f'Save Workfile {src_file} ...')



