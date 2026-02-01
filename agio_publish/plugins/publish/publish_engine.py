import logging

from agio_pipe.publish.publish_engine_base_plugin import PublishEngineBasePlugin
from agio_pipe.publish.publish_session import PublishSession
from agio_publish.engine.runner import Runner

logger = logging.getLogger(__name__)


class EnginePlugin(PublishEngineBasePlugin):
    name = 'agio_publish_engine'

    def execute(self, session: PublishSession, **options):
        runner = Runner(session)
        return runner.run(**options)
