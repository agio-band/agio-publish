import logging

from agio_pipe.entities.published_file import APublishedFile
from agio_pipe.entities.version import AVersion
from agio_pipe.publish.instance import PublishInstance
from agio_pipe.schemas.version import PublishedFileFull


logger = logging.getLogger(__name__)


def create_product_version(instance: PublishInstance) -> AVersion:
            instance: PublishInstance
            version = AVersion.create(
                product_id=instance.product.id,
                task_id=instance.task.id,
                version=instance.version,
            )
            files = []
            for file in instance.get_value('published_files'):
                file: PublishedFileFull
                published_file = APublishedFile.create(
                    version_id=version.id,
                    path=file.relative_path,
                )
                published_file_data = {
                    **published_file.to_dict(),
                    'orig_path': file.orig_path  # add original path
                }
                files.append(published_file_data)
            logger.info('Create version %s for %s %s/%s' % (
                instance.version,
                instance.task,
                instance.product.name, instance.product.variant,
            ))
            instance.set_results(version, files)
            return version