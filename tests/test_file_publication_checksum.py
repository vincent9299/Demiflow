"""Historical file verification cannot adopt a replaced or growing target."""
import pytest

from demiflow.execution.contracts.recovery_contract import UnresolvedCommit
from demiflow.execution.outputs.file_sink import _digest, _info


def test_file_checksum_obeys_deadline_between_chunks(tmp_path):
    path = tmp_path / 'large'
    path.write_bytes(b'x' * (2 * 1024 * 1024))
    checks = []
    def deadline():
        checks.append(1)
        if len(checks) == 2:
            raise TimeoutError('original reader deadline')
    with pytest.raises(TimeoutError, match='original reader deadline'):
        _digest(path, check_stop=deadline)
    assert len(checks) == 2


@pytest.mark.parametrize('change', ['append', 'replace'])
def test_file_checksum_refuses_midread_target_change(tmp_path, change):
    path = tmp_path / 'target'
    path.write_bytes(b'original')
    initial, changed = _info(path), []
    def mutate():
        if changed:
            return
        changed.append(True)
        if change == 'append':
            with path.open('ab') as stream:
                stream.write(b'later')
        else:
            replacement = tmp_path / 'replacement'
            replacement.write_bytes(b'original')
            replacement.replace(path)
    with pytest.raises(UnresolvedCommit, match='changed'):
        _digest(path, expected=initial, check_stop=mutate)
