"""The thread that logs the lines of the extension.

The extension queues a line for each event of the core, of the catalog
mirrors and of the vectors, and starts this thread when a store opens. The
loop is Python code, so no frame of the extension waits for a handler of
`logging`.
"""

import logging
import threading
import traceback


def start(take):
    """Start the thread. `take` waits for lines and returns them."""
    threading.Thread(target=run, args=(take,), name="zoe-log", daemon=True).start()


def run(take):
    """Log the lines of `take` until it returns None.

    A line is the name of its logger, its level and its text. An error of a
    filter or of a handler goes to stderr and does not end the thread.
    """
    while (lines := take()) is not None:
        for name, level, text in lines:
            try:
                logging.getLogger(name).log(level, "%s", text)
            except BaseException:
                traceback.print_exc()
