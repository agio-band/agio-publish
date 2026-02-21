from agio.core import chips
from agio.core.events import emit
from agio_publish.engine.base_step_executor import SessionStepBase
from agio_publish.exceptions import RunnerSuspendedError


@chips.register(collection_name='publish_steps')
class StartBlockStep(SessionStepBase):
    name = "start_block"
    is_auto_step = True

    def execute(self, **kwargs) -> None:
        emit('pipe.publish.before_start_block', {
            'block': self.context.current_block,
            'instances': self.context.instances,
            'context': self.context,
        })
        if (kwargs.get('pause_before_block') == self.context.current_block.name
                and not self.get_context_value('is_suspended', False)):
            self.set_context_value('is_suspended', True)
            self.logger.info(f'Session suspended. ID: {self.context.session.id}')
            raise RunnerSuspendedError


@chips.register(collection_name='publish_steps')
class EndBlockStep(SessionStepBase):
    name = "end_block"
    is_auto_step = True

    def execute(self, **kwargs) -> None:
        emit('pipe.publish.block_completed', {
            'block': self.context.current_block,
            'instances': self.context.instances,
            'context': self.context,
        })
        if (kwargs.get('pause_after_block') == self.context.current_block.name
                and not self.get_context_value('is_suspended', False)):
            self.set_context_value('is_suspended', True)
            self.logger.info(f'Session suspended. ID: {self.context.session.id}')
            raise RunnerSuspendedError
