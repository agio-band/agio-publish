# from agio.core import chips
from agio_publish.engine.base_step_executor import BaseStepExecutor


# @chips.register(collection_name='publish_steps') # uncomment to activate example chip
class ExampleStep(BaseStepExecutor):
    name = "example_step"

    def execute(self, **kwargs) -> None:
        """Example step"""
        # self.context.set_session_data('session_value', 'value')
        # self.context.set_instance_data('instance_value', 'value')
        # self.set_context_value('step_value', 'value')
        # current_step = self.context.current_step
        # current_block = self.context.current_block
        # current_instance_list = self.context.instances # for batch
        # current_instance = self.context.current_instance
        # product = current_instance.product
        # path_to_save = self.output_dir
        # temp_dir = self.tempdir
        # inputs = self.get_inputs()



