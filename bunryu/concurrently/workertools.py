from __future__ import annotations

import os

CPU_COUNT = os.cpu_count() or 1

# Work item of T should be:
#  - picklable (e.g. not a lambda or a local function)
#  - value type (object == pickle.loads(pickle.dumps(object)))
#  - relatively small (e.g. not a large image, but a URL to it or a local path)

# Handler factory should be:
#  - picklable (e.g. not a lambda or a local function), so it can be sent to another process
