import logging

from agio.core import chips
from agio_publish.engine.base_step_executor import BaseStepExecutor
from agio_publish import exceptions as ex


logger = logging.getLogger(__name__)

@chips.register(collection_name='publish_steps')
class ValidateSourcesStep(BaseStepExecutor):
    name = "validate_sources"

    def execute(self, **kwargs) -> None:
        src = self.context.current_instance.sources
        self.logger.debug(f"Source items count: {len(src)} ({src})")
        if not src and self.options.get("required", True):
            raise ex.StepInputValueError("No input source items")
        if fixed_count := self.options.get("exact_count"):
            if len(src) != fixed_count:
                raise ex.ValidationError(f"Expected {fixed_count} items, got {len(src)}")
        if min_count := self.options.get("min_count") is not None:
            if len(src) < min_count:
                raise ex.ValidationError(f"Expected at least {min_count} items, got {len(src)}")
        if max_count := self.options.get("max_count") is not None:
            if len(src) > max_count:
                raise ex.ValidationError(f"Expected at most {max_count} items, got {len(src)}")
        for item in src:
            if not item.strip():
                raise ex.ValidationError(f"Source item {item!r} is empty")



