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
            depends_on:
              - instance: review
                label: review_raw_images
    """
    name = "import_outputs"

    def execute(self, **kwargs) -> None:
        """
        Execute the import: find source files by instance+label and import them.
        """
        deps = self.get_depend_steps()
        if not deps:
            self.logger.warning("No dependencies specified for import_outputs")
            return
        
        # Get hardlinks option (default True)
        hardlinks = self.options.get('hardlinks', True)
        
        imported_paths = []
        
        for dep in deps:
            if not dep.label:
                self.logger.warning(f"Dependency must specify a label: {dep}")
                continue
            
            # Get outputs from the specified instance by label
            source_paths = self.context.get_outputs_by_instance_and_label(
                dep.instance, 
                dep.label
            )
            
            if not source_paths:
                self.logger.warning(
                    f"No outputs found with label '{dep.label}' from instance '{dep.instance}'"
                )
                continue
            
            # Import each file
            for source_path in source_paths:
                # Convert to absolute path if relative
                if not Path(source_path).is_absolute():
                    source_path = self.context.session.tempdir / source_path
                
                imported_path = self.import_files(Path(source_path), hardlinks=hardlinks)
                if imported_path:
                    imported_paths.append(imported_path)
        
        if imported_paths:
            self.logger.info(f"Imported {len(imported_paths)} file(s)")
            # Set as outputs for this step
            self.context.set_instance_outputs(imported_paths)
        else:
            self.logger.warning("No files were imported")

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
        
        # Create destination path in temp directory
        dest_path = self.tempdir / source_path.name
        
        # Ensure temp directory exists
        self.tempdir.mkdir(parents=True, exist_ok=True)
        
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
