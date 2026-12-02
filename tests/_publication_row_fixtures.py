"""Small original business bodies kept separate from pytest instrumentation."""
def project(row):
    return {'id': row['id'], 'value': ('测试🙂"\\', b'\x00\xff', -0.0), 'out': row['id'] * 2}
