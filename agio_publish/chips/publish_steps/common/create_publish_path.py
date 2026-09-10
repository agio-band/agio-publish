import copy
import re
from pathlib import Path

from agio.core import chips
from agio_publish.engine.base_step_executor import BaseStepExecutor, InstanceStepBase
from agio_pipe.utils import template_solver
from agio_publish.exceptions import PublishProcessingError
from agio_pipe.utils import template_utils


@chips.register(collection_name='publish_steps')
class CreatePublishPathStep(InstanceStepBase):
    name = "create_publish_path"

    def execute(self, **kwargs) -> None:
        solving_options = self.options.get('publish_path_templates')
        if not solving_options:
            raise PublishProcessingError('Publish template name not specified in step options')
        path_templates = self.get_templates()
        inputs = self.get_inputs()[0].data
        if not inputs:
            raise PublishProcessingError('No input files specified')
        # main context dict for solve templates
        ctx = {
            **self.context.collect_context(),
            **self.options,
        }
        solver = template_solver.TemplateSolver(path_templates)
        solved_paths = []
        unique_list = set()
        for path in inputs:
            path: Path
            rel_path = path.relative_to(self.context.session.tempdir)
            path_ctx = copy.deepcopy(ctx)
            path_ctx.update(dict(
                ext=path.suffix.strip('.'),
                original_name=path.stem
            ))
            template = template_utils.filter_template(rel_path, solving_options, path_ctx)
            variables = template.get('variables')
            if variables:
                path_ctx.update(variables)
            solved_path = solver.solve(template['name'], path_ctx)
            if solved_path in unique_list:
                raise PublishProcessingError(f'Duplicate solution found for: {solved_path}')
            unique_list.add(solved_path)
            solved_paths.append(
                dict(
                    input_file=path,
                    output_file=solved_path
                )
            )
            self.logger.info('Publish path created: %s', solved_path)
        self.context.set_instance_data('solved_publish_path', solved_paths)

    def get_templates(self):
        all_templates = self.settings.get('agio_pipe.publish_templates')
        template_list = {tmpl.name: tmpl.template for tmpl in all_templates}
        return template_list
