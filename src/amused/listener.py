"""Recovery for Linux Unix-socket accept errors shared by both listeners."""

import errno
import logging


def accept_retry_delay(exc: OSError) -> float:
    if exc.errno in (errno.ECONNABORTED, errno.EINTR):
        return 0
    if exc.errno in (errno.EMFILE, errno.ENFILE, errno.ENOBUFS, errno.ENOMEM):
        logging.getLogger(__name__).warning("temporarily unable to accept: %s", exc.strerror)
        return 0.25
    raise exc
