r"""Isolate the pre-removal SDK used in historical replay, outside the wheel.

Rebuild with TZ=UTC git archive --format=zip -o eval/agent-v1.zip \
    3de97f9 src/streampilot/agent src/streampilot/sdk.py \
    src/streampilot/planning/catalog.py 'tests/test_agent_*.py'
"""

from hashlib import sha256
from pathlib import Path
from zipfile import ZipFile

_archive = Path(__file__).with_name("agent-v1.zip")
if (
    sha256(_archive.read_bytes()).hexdigest()
    != "9190f0cd02c0cc480497ddae9197ee72d53f7f76b326091d25c9b7e966acbea6"
):
    raise ValueError("archived SDK checksum mismatch")

# Restrict zip imports to this package. Live streampilot imports stay untouched.
__path__ = [str(_archive / "src" / "streampilot")]


def restore(root: Path):
    """Restore source and test inputs in a disposable replay tree."""
    with ZipFile(_archive) as sources:
        sources.extractall(root)
