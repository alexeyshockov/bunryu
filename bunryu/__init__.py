import logging
from importlib.metadata import version, PackageNotFoundError

try:
    __version__ = version("bunryu")
except PackageNotFoundError:
    # https://packaging.python.org/en/latest/specifications/version-specifiers/#developmental-releases
    __version__ = "0.0.0.dev1"


__all__ = ["__version__"]


# Set up logging according to the best practices:
# https://docs.python.org/3/howto/logging.html#configuring-logging-for-a-library
logging.getLogger("bunryu").addHandler(logging.NullHandler())
