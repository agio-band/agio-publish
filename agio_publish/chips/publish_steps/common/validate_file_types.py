import logging
import mimetypes
from fnmatch import fnmatch
from pathlib import Path

from agio.core import chips
from agio_publish.engine.base_step_executor import InstanceStepBase
from agio_publish import exceptions as ex


logger = logging.getLogger(__name__)

@chips.register(collection_name='publish_steps')
class ValidateFileTypesStep(InstanceStepBase):
    name = "validate_file_types"

    def execute(self, **kwargs) -> None:
        src = self.context.current_instance.sources
        self.logger.debug(f"Source items count: {len(src)} ({src})")
        ftypes = self.options.get("file_types", ())
        if ftypes:
            ftypes = [t.strip('.') for t in ftypes]
            for file in src:
                if Path(file).suffix.strip('.') not in ftypes:
                    raise TypeError(f"File type '{file}' is not supported")
        mtypes = self.options.get("file_mimetypes", ())
        if mtypes:
            for file in src:
                file_mime_type = mimetypes.guess_type(file)[0]
                if not any(fnmatch(file_mime_type, pat) for pat in mtypes):
                    raise TypeError(f"File mimetype '{file_mime_type}' is not supported")
