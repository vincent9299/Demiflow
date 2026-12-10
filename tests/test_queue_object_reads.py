"""The ordinary bounded object reader survives business queue retirement."""
import hashlib
import pytest
from demiflow.objects import read_local_object


@pytest.mark.parametrize('kind',['corrupt','missing','target_symlink','parent_symlink'])
def test_actual_bounded_reader_guards_content_and_paths(tmp_path,kind):
    root=tmp_path/'objects';root.mkdir()
    body=b'ordinary content';digest=hashlib.sha256(body).hexdigest()
    target=root/'content';target.write_bytes(body)
    assert read_local_object(target.as_uri(),digest,root=root,max_bytes=1024)==body
    if kind=='corrupt':target.write_bytes(b'broken')
    elif kind=='missing':target.unlink()
    elif kind=='target_symlink':
        outside=tmp_path/'outside';target.rename(outside);target.symlink_to(outside)
    else:
        moved=tmp_path/'moved';root.rename(moved);root.symlink_to(moved,target_is_directory=True)
    with pytest.raises((ValueError,OSError)):
        read_local_object(target.as_uri(),digest,root=root,max_bytes=1024)
