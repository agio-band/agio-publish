import logging
import os
import shutil
from pathlib import Path

from agio.core import chips
from agio_publish.engine.base_step_executor import InstanceStepBase


logger = logging.getLogger(__name__)


@chips.register(collection_name='publish_steps')
class MergeOutputsStep(InstanceStepBase):
    """
    Merge outputs from multiple steps (from current or other instances) into one directory.

    This step collects output files from multiple sources based on labels and
    copies/links them all to the current step's temp directory.

    Options:
        - sources: list of dicts with:
            - instance: instance name (optional, defaults to current instance)
            - step: step name (optional, if not specified searches by label only)
            - label: label to search for (required)
        - hardlinks: use hard links instead of copying (default: True)
        - flatten: if True, put all files in root of output dir (default: True)
                   if False, create subdirectories per source

    Example config:
        - name: merge_outputs
          options:
            sources:
              - instance: review
                tag: review_raw_images
              - instance: workfile
                step: save_workfile
                tag: workfile_output
              - label: local_outputs  # from current instance
    """
    name = "merge_outputs"

    def execute(self, **kwargs) -> None:
        """
        Execute the merge: collect files from multiple sources and merge them.
        """
        sources = self.options.get('sources', [])
        if not sources:
            self.logger.warning("No sources specified for merge_outputs")
            return

        # Get options
        hardlinks = self.options.get('hardlinks', True)
        flatten = self.options.get('flatten', True)

        merged_paths = []

        for source_config in sources:
            if not isinstance(source_config, dict):
                self.logger.warning(f"Invalid source config: {source_config}")
                continue

            # Parse source config
            source_instance = source_config.get('instance')
            source_step = source_config.get('step')
            source_label = source_config.get('label')

            if not source_label:
                self.logger.warning(f"Source must specify a label: {source_config}")
                continue

            # If instance not specified, use current instance
            if source_instance is None:
                source_instance = self.context.current_instance.name

            # Get outputs based on instance, step, and label
            source_paths = self._get_source_outputs(
                instance_name=source_instance,
                step_name=source_step,
                label=source_label
            )

            if not source_paths:
                self.logger.warning(
                    f"No outputs found for instance='{source_instance}', "
                    f"step='{source_step}', label='{source_label}'"
                )
                continue

            # Import each file
            for source_path in source_paths:
                # Convert to absolute path if relative
                if not Path(source_path).is_absolute():
                    source_path = self.context.session.tempdir / source_path

                # Determine destination path
                if flatten:
                    dest_path = self.tempdir / source_path.name
                else:
                    # Create subdirectory per source
                    source_id = f"{source_instance}_{source_step or 'any'}_{source_label}"
                    source_dir = self.tempdir / source_id
                    source_dir.mkdir(parents=True, exist_ok=True)
                    dest_path = source_dir / source_path.name

                imported_path = self._import_file(source_path, dest_path, hardlinks=hardlinks)
                if imported_path:
                    merged_paths.append(imported_path)

        if merged_paths:
            self.logger.info(f"Merged {len(merged_paths)} file(s) from {len(sources)} source(s)")
            # Set as outputs for this step
            self.context.set_instance_outputs(merged_paths)
        else:
            self.logger.warning("No files were merged")

    def _get_source_outputs(
            self,
            instance_name: str,
            step_name: str = None,
            label: str = None
    ) -> list[Path]:
        """
        Get output files from a specific source.

        Args:
            instance_name: Name of the instance to get outputs from
            step_name: Optional step name to filter by
            label: Label to search for

        Returns:
            List of Path objects for the output files
        """
        # Case 1: Only label specified (search from current or specified instance)
        if not step_name:
            # Search by label only - find last matching output
            if instance_name == self.context.current_instance.name:
                # From current instance
                return self.context.get_instance_outputs(label=label)
            else:
                # From another instance
                return self.context.get_outputs_by_instance_and_label(instance_name, label)

        # Case 2: Both step and label specified (need to find specific step)
        # This requires looking through the instance's outputs history
        if instance_name == self.context.current_instance.name:
            # From current instance - find outputs from specific step with label
            return self._find_outputs_by_step_and_label(
                self.context.current_instance,
                step_name,
                label
            )
        else:
            # From another instance - need to find the instance first
            target_instance = None
            for inst in self.context.session.iter_instances():
                if inst.name.lower() == instance_name.lower():
                    target_instance = inst
                    break

            if not target_instance:
                self.logger.warning(f"Instance '{instance_name}' not found")
                return []

            return self._find_outputs_by_step_and_label(
                target_instance,
                step_name,
                label
            )

    def _find_outputs_by_step_and_label(
            self,
            instance,
            step_name: str,
            label: str
    ) -> list[Path]:
        """
        Find outputs from a specific step with a specific label.

        Args:
            instance: Instance to search in
            step_name: Name of the step
            label: Label to filter by

        Returns:
            List of Path objects for matching outputs
        """
        output_list = instance.get_value('_outputs', [])

        # Search from last to first (as per label search convention)
        for item in reversed(output_list):
            # Check step name
            if item.get('step_name') != step_name:
                continue

            # Check label
            item_labels = item.get('labels', [])
            if label in item_labels:
                return item.get('data', [])

        return []

    def _import_file(
            self,
            source_path: Path,
            dest_path: Path,
            hardlinks: bool = True
    ) -> Path | None:
        """
        Import a single file to the destination.

        Args:
            source_path: Path to the source file
            dest_path: Destination path
            hardlinks: If True, create hard links instead of copying

        Returns:
            Path to the imported file, or None if failed
        """
        if not source_path.exists():
            self.logger.error(f"Source file does not exist: {source_path}")
            return None

        if not source_path.is_file():
            self.logger.error(f"Source path is not a file: {source_path}")
            return None

        # Ensure parent directory exists
        dest_path.parent.mkdir(parents=True, exist_ok=True)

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
                    return dest_path
                except Exception as copy_err:
                    self.logger.error(f"Failed to copy {source_path}: {copy_err}")
                    return None
            else:
                self.logger.error(f"Failed to import {source_path}: {e}")
                return None
