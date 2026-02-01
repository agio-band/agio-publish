
class PublishProcessingError(Exception):
    pass

class CyclicDependencyError(PublishProcessingError):
    pass


class DependencyNotFound(PublishProcessingError):
    pass


class DependencyError(PublishProcessingError):
    pass


class SessionNotFoundError(PublishProcessingError):
    pass


class RunnerSuspendedError(PublishProcessingError):
    pass