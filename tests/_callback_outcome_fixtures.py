import json
import os
from pathlib import Path
import pytest


@pytest.fixture
def callback_events(tmp_path, monkeypatch):
    from _callback_outcome_probe import install
    path = tmp_path/'callback-outcomes.jsonl'
    monkeypatch.setenv('DEMIFLOW_TEST_CALLBACK_OUTCOMES', str(path))
    directory = tmp_path/'callback-observer';directory.mkdir()
    (directory/'sitecustomize.py').write_text('from _callback_outcome_probe import install; install()\n')
    monkeypatch.setenv('PYTHONPATH', str(directory)+os.pathsep+str(Path(__file__).parent)
                      +os.pathsep+os.environ.get('PYTHONPATH',''))
    install(monkeypatch)
    def read(event=None):
        if not path.exists():
            return []
        assert path.stat().st_size <= 1024**2
        values = [json.loads(line) for line in path.read_text().splitlines()]
        return [value for value in values if event is None or value['event']==event]
    return read
