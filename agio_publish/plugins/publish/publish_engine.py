import logging

from agio_pipe.publish.publish_engine_base_plugin import PublishEngineBasePlugin
from agio_publish.engine import runner

logger = logging.getLogger(__name__)


class EnginePlugin(PublishEngineBasePlugin):
    name = 'agio_publish_engine'
    open_ui_function = 'agio_publish.ui.show_dialog'

    def start_publish(self, **options):
        r = runner.Runner(self.session)
        return r.run(**options)
