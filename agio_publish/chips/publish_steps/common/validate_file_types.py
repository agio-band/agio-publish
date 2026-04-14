import logging
import mimetypes
from fnmatch import fnmatch
from pathlib import Path

from agio.core import chips
from agio_publish.engine.base_step_executor import InstanceStepBase

logger = logging.getLogger(__name__)


@chips.register(collection_name='publish_steps')
class ValidateFileTypesStep(InstanceStepBase):
    name = "validate_file_types"

    def execute(self, **kwargs) -> None:
        src = self.get_instance_sources()
        self.logger.debug(f"Source items count: {len(src)} ({src})")
        file_types = self.options.get("supported_file_types", ())
        if file_types:
            file_types = [t.strip('.').lower() for t in file_types]
            for file in src:
                file = Path(file)
                if file.suffix.strip('.').lower() not in file_types:
                    raise TypeError(f"File type '{file.name}' is not supported")
        mime_types = self.options.get("allowed_mimefile_types", ())
        if mime_types:
            for file in src:
                file_mime_type = mimetypes.guess_type(file)[0]
                if not any(fnmatch(file_mime_type, pat) for pat in mime_types):
                    raise TypeError(f"File {file} with mimetype '{file_mime_type}' is not supported")
