from agio.core import chips
from agio_pipe.entities.version import AVersion
from agio_pipe.publish.instance import PublishInstance
from agio_publish.engine.base_step_executor import SessionStepBase


@chips.register(collection_name='publish_steps')
class PublishReportStep(SessionStepBase):
    name = "report"

    def execute(self, **kwargs) -> None:
        self.logger.info("Executing report step...")
        results = self.context.collect_results()
        if not results:
            raise Exception('No outputs')
        # TODO: send report to tracker
        print('='*55)
        for res in results:
            vers = res['new_version']
            instance = res['instance']
            print(f'{instance.product.name}/{instance.product.variant} v{vers.version_number}')
            files = res['published_files']
            for f in files:
                print(f'  {f["path"]}')
        print('='*55)

