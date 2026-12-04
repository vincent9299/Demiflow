"""Explicit Arrow CSV options for local Dataset readers and native joins."""
import csv
import io

from demiflow.execution.contracts.dataflow_errors import DataflowError


def bounded_csv_rows(stream, *, record_bytes, workspace_bytes, check_stop, admit=None, **dialect):
    """Feed the CSV parser one bounded logical record at a time.

    Count possible fields conservatively, including delimiters inside quotes.
    This bounds parser buffers and field containers before they are allocated.
    Each logical record gets its own allowance, including multifile headers.
    ``admit`` (optional) receives the record's complete next peak before each
    physical read, so the caller composes it with its original grant.
    """
    delimiter = dialect.get('delimiter', ',')
    remaining = workspace_bytes
    raw_remaining = record_bytes

    def lines():
        nonlocal remaining, raw_remaining
        while True:
            if check_stop is not None:
                check_stop()
            # Reserve for UTF-8 conversion, decoded text and the CSV parser's
            # Unicode field workspace. Read one extra character to detect
            # overflow without handing a truncated physical line to the parser.
            limit = min(raw_remaining, max(0, (remaining - 128) // 16))
            if admit is not None:
                # Already consumed record workspace plus this read's worst case.
                admit(workspace_bytes - remaining + 16 * (limit + 1) + 128)
            line = stream.readline(limit + 1)
            if not line:
                return
            if len(line) > limit:
                raise DataflowError('BUDGET_EXCEEDED', 'CSV record exceeds its input workspace')
            size = len(line) if line.isascii() else len(line.encode('utf-8'))
            remaining -= 16 * size + 128 * line.count(delimiter)
            raw_remaining -= size
            if remaining < 128 or raw_remaining < 0:
                raise DataflowError('BUDGET_EXCEEDED', 'CSV record exceeds its input workspace')
            box = [line]
            del line
            yield box.pop()

    reader = csv.reader(lines(), **dialect)
    while True:
        remaining, raw_remaining = workspace_bytes, record_bytes
        try:
            yield next(reader)
        except StopIteration:
            return


def string_csv_rows(stream, *, record_bytes, workspace_bytes, check_stop, admit=None, hold=None):
    """Preserve the default DictReader row and blank-line semantics."""
    # The header and current row can coexist. The encoder accounts for the
    # actual row separately, including the mapping and its tagged values.
    import sys
    header = [0]
    record_admit = None if admit is None else (lambda peak: admit(header[0] + peak))
    rows = bounded_csv_rows(stream, record_bytes=record_bytes,
                            workspace_bytes=workspace_bytes // 2, check_stop=check_stop,
                            admit=record_admit)
    names = next(rows, None)
    if names is None:
        return
    # The parsed header stays alive for every later row of this file.
    header[0] = sys.getsizeof(names) + sum(sys.getsizeof(name) for name in names)
    if hold is not None:
        hold(header[0])
    for values in rows:
        if not values:
            continue
        box = [dict(zip(names, values))]
        if len(values) > len(names):
            box[0][None] = values[len(names):]
        elif len(values) < len(names):
            box[0].update(dict.fromkeys(names[len(values):]))
        # Only the header stays bound while the consumer holds this row.
        del values
        yield box.pop()


def arrow_csv_input(stream, path):
    import pyarrow as pa

    try:
        codec = pa.Codec.detect(path)
    except (TypeError, ValueError):
        # Arrow reports the absence of a known suffix as an exception.
        codec = None
    return pa.input_stream(stream, compression=codec.name if codec else None)


def fixed_csv_options(source):
    options = dict(source.options)
    if not options or set(options) - {'read_options', 'parse_options', 'convert_options'}:
        return None
    import pyarrow as pa
    import pyarrow.csv as pacsv

    read = options.get('read_options') or pacsv.ReadOptions()
    parse = options.get('parse_options') or pacsv.ParseOptions()
    convert = options.get('convert_options') or pacsv.ConvertOptions()
    if (len(source.paths) != 1 or read.column_names or read.autogenerate_column_names
            or read.skip_rows or read.skip_rows_after_names or read.encoding.lower() != 'utf8'
            or parse.invalid_row_handler or not parse.double_quote or parse.escape_char
            or not parse.ignore_empty_lines or convert.include_columns or convert.strings_can_be_null
            or not convert.column_types or not all(pa.types.is_string(t) for t in convert.column_types.values())):
        return None
    return parse, convert


def fixed_csv_columns(path, *, options, stream, record_bytes, workspace_bytes, check_stop):
    parse, convert = options
    with (arrow_csv_input(stream, path) as binary,
          io.TextIOWrapper(binary, newline='', encoding='utf-8-sig') as text):
        names = next(bounded_csv_rows(
            text, record_bytes=record_bytes, workspace_bytes=workspace_bytes,
            check_stop=check_stop, delimiter=parse.delimiter, quotechar=parse.quote_char or '"',
            quoting=csv.QUOTE_MINIMAL if parse.quote_char else csv.QUOTE_NONE), None)
    if names is None:
        return None
    if len(names) != len(set(names)) or not names or any(not n for n in names):
        raise ValueError('CSV header must have unique nonempty column names')
    if set(convert.column_types) != set(names):
        return None
    return names


def arrow_csv_rows(source):
    import pyarrow.csv as pacsv
    for path in source.paths:
        with pacsv.open_csv(path, **dict(source.options)) as reader:
            for batch in reader:
                yield from batch.to_pylist()
