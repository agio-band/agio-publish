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
        mime_types = self.options.get("allowed_mimetypes", ())
        if mime_types:
            mime_types = {'application/octet-stream': ['.ma', '.mb', '.HIP', '.max']}
            full_ext_list = []
            for mimetype, ext_list in mime_types.items():
                full_ext_list.extend(list(map(str.lower, ext_list)))
            for file in src:
                file_mime_type = mimetypes.guess_type(file)[0]
                suffix = Path(file).suffix
                if suffix not in full_ext_list:
                    raise TypeError(f"File {file} with mimetype '{file_mime_type}' and extension {suffix} is not supported for current product")
