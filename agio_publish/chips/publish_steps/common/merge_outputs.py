import logging
import os
import shutil
from pathlib import Path
from itertools import count

from agio.core import chips
from agio_publish.engine.base_step_executor import InstanceStepBase
from agio_publish.engine.utils import StepOutput

logger = logging.getLogger(__name__)


@chips.register(collection_name='publish_steps')
class MergeOutputsStep(InstanceStepBase):
    """
    Merge outputs from multiple steps into one directory as flatten sequence.

    TODO: check frame size and file formats
    """
    name = "merge_outputs"

    def execute(self, **kwargs) -> None:
        sources = self.get_inputs(get_all=True)
        if not sources:
            self.logger.warning("No sources specified for merge_outputs")
            return

        hardlinks = self.options.get('hardlinks', True)
        filename = self.options.get('filename', 'frame_')

        merged_paths = []
        counter = count()
        for output in sources:
            output: StepOutput
            for source_path in output.data:
                if not Path(source_path).is_absolute():
                    source_path = self.context.session.tempdir / source_path
                target_filename = f'{filename}_{next(counter):05d}{source_path.suffix}'
                dest_path = self.tempdir / target_filename

                imported_path = self._import_file(source_path, dest_path, hardlinks=hardlinks)
                if imported_path:
                    merged_paths.append(imported_path)

        if merged_paths:
            self.logger.info(f"Merged {len(merged_paths)} file(s) from {len(sources)} source(s)")
            self.set_output(merged_paths)
        else:
            self.logger.warning("No files were merged")

    def _import_file(
            self,
            source_path: Path,
            dest_path: Path,
            hardlinks: bool = True
    ) -> Path | None:
        if not source_path.exists():
            raise OSError(f"Source file does not exist: {source_path}")

        if not source_path.is_file():
            raise OSError(f"Source path is not a file: {source_path}")
        dest_path.parent.mkdir(parents=True, exist_ok=True)
        if dest_path.exists():
            dest_path.unlink()
        try:
            if hardlinks:
                os.link(source_path, dest_path)
                self.logger.debug(f"Created hard link {dest_path} -> {source_path}")
            else:
                shutil.copy2(source_path, dest_path)
                self.logger.debug(f"Copied {source_path} to {dest_path}")
            return dest_path
        except OSError as e:
            if hardlinks and e.errno == 18:  # EXDEV - cross-device link
                self.logger.warning(
                    f"Hard link failed (cross-device): {e}. Falling back to copy."
                )
                try:
                    shutil.copy2(source_path, dest_path)
                    return dest_path
                except Exception as copy_err:
                    raise OSError(f"Failed to copy {source_path}: {copy_err}")
            else:
                raise OSError(f"Failed to import {source_path}: {e}")
