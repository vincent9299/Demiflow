"""Control rendezvous remains usable with a managed run's long scratch path."""
from pathlib import Path
import stat
import tempfile

from demiflow.execution.exchange.dataflow_transport import PeerBuffers
from test_dataflow_compile_inputs import BOUNDS


def test_private_unix_socket_does_not_inherit_long_business_tmpdir(tmp_path, monkeypatch):
    root = tmp_path / ('managed-run-' + 'x' * 110)
    root.mkdir()
    monkeypatch.setenv('TMPDIR', str(root))
    monkeypatch.setattr(tempfile, 'tempdir', str(root))
    peer = PeerBuffers(bounds=BOUNDS)
    directory = Path(peer._unix).parent
    try:
        assert len(peer._unix.encode()) < 108
        assert directory != root and stat.S_IMODE(directory.stat().st_mode) == 0o700
        assert stat.S_ISSOCK(Path(peer._unix).stat().st_mode)
        assert not tuple(root.iterdir())
    finally:
        peer.close()
    assert not directory.exists() and peer._files == 0
