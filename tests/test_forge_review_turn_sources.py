"""A turn is reviewed before the host records its observed changes (development loop: review sources)."""
import hashlib
import json

from demiflow.forge.development import assess_turn
from test_forge_development_loop import response_for


def _sha(text):
    return hashlib.sha256(text.encode()).hexdigest()


def test_review_counts_this_turns_edits_over_the_ones_already_recorded(tmp_path):
    (tmp_path / 'README.md').write_text('notes v2\n')
    (tmp_path / 'source.py').write_text('value = 2\n')
    # What the host has recorded so far: an earlier turn changed README from v0 to v1.
    stored = {'README.md': dict(before='notes v0\n', after_sha256=_sha('notes v1\n'))}
    # This turn, not yet recorded: README edited again, source.py edited for the first time.
    current = {'README.md': dict(before='notes v1\n', after_sha256=_sha('notes v2\n')),
               'source.py': dict(before='value = 1\n', after_sha256=_sha('value = 2\n'))}
    seen = []

    def reviewer(prompt):
        seen.append(json.loads(prompt.split('\n\n')[-1])['files'])
        return response_for(prompt)

    author = dict(provider='codex', session='s', completed=True, acknowledged=True, cleanup='complete')
    receipt = assess_turn(tmp_path, author=author, goal=lambda: ('Set value to 2', stored), prior_sources=current,
                          changes=[dict(path='README.md'), dict(path='source.py')], reviewer=reviewer,
                          inspect=False, auto_review=True)
    assert receipt['review']['status'] == 'passed', receipt['review']
    files, = seen
    assert {'README.md', 'source.py'} <= set(files)
    # Each file is reviewed from its earliest recorded content to what is on disk now.
    assert 'notes v0' in files['README.md']['before'] and 'notes v2' in files['README.md']['after']
    assert 'value = 1' in files['source.py']['before'] and 'value = 2' in files['source.py']['after']
