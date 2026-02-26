import logging
import os
import shutil
from pathlib import Path

from agio.core import chips
from agio_publish.engine.base_step_executor import InstanceStepBase


logger = logging.getLogger(__name__)


@chips.register(collection_name='publish_steps')
class ImportOutputsStep(InstanceStepBase):
    """
    Import outputs from another instance based on depends_on with label.
    
    This step finds output files from a specified instance by label and
    imports them to the current step's temp directory.
    
    Example config:
        - name: import_outputs
          options:
            inputs:
              - instance: instance_name
                step: step_name
                tag: tag_name
    """
    name = "import_outputs"

    def execute(self, **kwargs) -> None:
        """
        Execute the import: find source files by instance+label and import them.
        """
        # Get hardlinks option (default True)
        hardlinks = self.options.get('hardlinks', True)
        inputs = self.collect_inputs()

        for inp in inputs:
            ...

    def collect_inputs(self):
        return []

    def import_files(self, source_path: Path, hardlinks: bool = True) -> Path | None:
        """
        Import a single file to the current step's temp directory.
        
        Args:
            source_path: Path to the source file to import
            hardlinks: If True (default), create hard links instead of copying.
                      Hard links are faster and save disk space but require
                      source and destination to be on the same filesystem.
            
        Returns:
            Path to the imported file in the temp directory, or None if failed
        """
        if not source_path.exists():
            self.logger.error(f"Source file does not exist: {source_path}")
            return None
        
        if not source_path.is_file():
            self.logger.error(f"Source path is not a file: {source_path}")
            return None
        dest_path = self.output_dir / source_path.name
        try:
            if hardlinks:
                # Create hard link
                os.link(source_path, dest_path)
                self.logger.debug(f"Created hard link {dest_path} -> {source_path}")
            else:
                # Copy the file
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
                    self.logger.debug(f"Copied {source_path} to {dest_path}")
                    return dest_path
                except Exception as copy_err:
                    self.logger.error(f"Failed to copy {source_path}: {copy_err}")
                    return None
            else:
                self.logger.error(f"Failed to import {source_path}: {e}")
                return None
