"""Field-bound actors retain the native callable and lifecycle contract."""
from test_forge_runs import base, root, custom, execute, rows


def test_native_pure_actor_and_original_resource_lifecycle(root):
    flow = '''
from operators.custom import Prefix
def run(*, source, target):
    return data.read_lance(source['uri'], version=source['version']).map(Prefix,
        inputs={'text': 'question'}, output='prefixed', fn_constructor_args=['p:']).write_lance(
        target['uri'], mode='create').run()
'''
    operator = '''class Prefix:
    def __init__(self, prefix: str):
        self.prefix = prefix
    def __call__(self, text: str | None) -> str:
        return self.prefix + str(text)
'''
    result = execute(root, custom(root, flow, operators=operator))
    assert result['status'] == 'succeeded', result
    assert all(r['prefixed'].startswith('p:') for r in rows(root, result))
    expected = rows(root, result)
    closed = root / 'actor-closed.txt'
    hooks = operator + f'''    def close(self) -> None:
        with open({str(closed)!r}, 'a') as stream:
            stream.write(self.prefix + '\\n')
'''
    prepared = custom(root, flow, operators=hooks)
    assert not closed.exists()  # Inspection never constructs or closes an actor.
    result = execute(root, prepared)
    assert result['status'] == 'succeeded', result
    assert rows(root, result) == expected
    assert closed.read_text() == 'p:\n'
