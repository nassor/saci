"""PyIceberg opens `file:///C:/x` as `/C:/x` on Windows, which pyarrow rejects.

`install()` makes it drop the slash before the drive letter. It does nothing
off Windows. Both scripts of this directory call it first.
"""

import os
import re


def install():
    if os.name != "nt":
        return
    from pyiceberg.io import pyarrow as pa_io

    original = pa_io.PyArrowFileIO.parse_location

    def parse_location(location, properties=None):
        scheme, netloc, path = original(location, properties or {})
        if scheme == "file" and re.match(r"^/[A-Za-z]:", path):
            path = path[1:]
        return scheme, netloc, path

    pa_io.PyArrowFileIO.parse_location = staticmethod(parse_location)
