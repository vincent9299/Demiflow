"""Business declarations only; control fixtures are outside the sealed dependency set."""
def _summarize(row):
    return {'value': row['value'] + 1, 'payload_bytes': len(row['payload'])}

