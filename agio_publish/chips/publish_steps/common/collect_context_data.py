from agio.core import chips
from agio_publish.engine.base_step_executor import InstanceStepBase


@chips.register(collection_name='publish_steps')
class CollectHostInfoStep(InstanceStepBase):
    name = "collect_context_info"

    def execute(self, **kwargs) -> None:
        self.context.set_instance_data('project', self.context.current_instance.project)
        self.context.set_instance_data('task', self.context.current_instance.task)
        self.context.set_instance_data('product', self.context.current_instance.product)
        self.context.set_instance_data('product_type', self.context.current_instance.product.type)
        self.context.set_instance_data('entity', self.context.current_instance.task.entity)
        self.context.set_instance_data('entity_type', self.context.current_instance.task.entity_type)
