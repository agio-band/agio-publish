from agio.core import chips
from agio_pipe.entities.version import AVersion
from agio_pipe.publish.instance import PublishInstance
from agio_publish.engine.base_step_executor import BatchStepBase


@chips.register(collection_name='publish_steps')
class PublishReportStep(BatchStepBase):
    name = "report"
    batch = True

    def execute(self, **kwargs) -> None:
        self.logger.info("Executing report step...")
        result = self.context.get_instances_data('created_versions')
        if not result:
            raise Exception('No outputs')
        # TODO: send report to tracker
        print('='*55)
        for instance, versions in result.items():
            instance: PublishInstance
            print('✅ Instance:', instance.name)
            for vers in versions:
                vers: AVersion
                print(f'  📄 {instance.product.name}/{instance.product.variant} v{vers.version_number}')
        print('='*55)

