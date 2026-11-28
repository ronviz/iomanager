from iomanager.exceptions.base_exception import IOManagerException


class CompressionError(IOManagerException):
    pass


class DecompressionError(IOManagerException):
    pass
