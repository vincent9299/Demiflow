"""Image source pixels produced into the original admitted Worker output owner."""
from math import prod

from ..contracts.dataflow_errors import DataflowError


def _layout(mode, width, height, path):
    from PIL import ImageMode
    import numpy as np
    description = ImageMode.getmode(mode)
    shape = (height, width) + (() if len(description.bands) == 1 else (len(description.bands),))
    dtype = np.dtype(description.typestr)
    strides, stride = [], dtype.itemsize
    for length in reversed(shape):
        strides.append(stride)
        stride *= length
    values = [dict(kind='ndarray', dtype=dtype.str, shape=list(shape), strides=list(reversed(strides)),
                   buffer_index=0, offset=0)]
    fields = [['image', 0]]
    if path is not None:
        values.append(dict(kind='scalar', value={'t': 'str', 'v': path}))
        fields.append(['path', 1])
    values.append(dict(kind='mapping', fields=fields))
    return dict(schema='demiflow.buffer_layout.v1', records=[{'value_index': len(values)-1}],
                values=values, buffers=[dict(length=prod(shape)*dtype.itemsize, alignment=1)])


def _encoded_size(layout, maximum):
    from ..contracts.record_codec import _json_shape, _string_size, _typed_shape
    array = layout['values'][0]
    length = layout['buffers'][0]['length']
    encoded = _json_shape(dict(t='numpy_array', dtype=array['dtype'], shape=array['shape'], v=''), maximum)[0]
    encoded += 4 * ((length + 2) // 3)
    fields = layout['values'][-1]['fields']
    size = 18 + max(0, len(fields)-1) + 3 + _string_size('image') + encoded
    if len(fields) == 2:
        path = layout['values'][1]['value']['v']
        size += 3 + _string_size('path') + _typed_shape(path, maximum, need='encoded')[0]
    if size > maximum:
        raise DataflowError('BUDGET_EXCEEDED', 'Image pixels exceed the original encoded row ceiling')
    return size


def read_image_row(reader, path, *, display_path):
    """Keep Pillow semantics, close its decoders before handing off the row.

    Raw encoder chunks fill the final allocation directly. Neither a complete
    raw bytes object nor an intermediate NumPy output precedes this allocation.
    All Python writable aliases leave scope before the physical owner seals it.
    """
    from PIL import Image
    from ..contracts.record_codec import admit_workspace, metadata_bytes
    from ..contracts.dataflow import stage_resident_bytes
    services, options = reader._services, reader._options
    bounds = services.bounds
    maximum = options.get('max_pixels', 64*1024*1024)
    size, mode = options.get('size'), options.get('mode')
    if type(maximum) is not int or maximum <= 0:
        raise DataflowError('INVALID_CONTRACT', 'Image max_pixels requires a positive integer')
    if size is not None and (type(size) not in (tuple, list) or len(size) != 2
            or any(type(n) is not int or n <= 0 for n in size)):
        raise DataflowError('INVALID_CONTRACT', 'Image size requires positive (height, width)')
    if mode is not None and (type(mode) is not str or mode not in Image.MODES):
        raise DataflowError('INVALID_CONTRACT', 'Image mode is not supported by Pillow')
    included_path = display_path if options.get('include_paths', False) else None
    with Image.open(path) as opened:
        width, height = opened.size
        target_height, target_width = size or (height, width)
        if max(width*height, target_width*target_height) > maximum:
            raise DataflowError('BUDGET_EXCEEDED', 'Image exceeds decode pixel budget')
        layout = _layout(mode or opened.mode, target_width, target_height, included_path)
        output_bytes = layout['buffers'][0]['length']
        _encoded_size(layout, bounds.max_row_bytes)
        from ..contracts.buffer_layout import validate_buffer_layout
        validate_buffer_layout(layout, bounds=bounds, allow_unbound=True)
        # Pillow allocates at least four bytes/pixel for its decoded RGB image.
        source_bytes = width*height*max(4, len(opened.getbands()))
        resized_bytes = (target_width*target_height*max(4, len(opened.getbands()))
                         if (width, height) != (target_width, target_height) else 0)
        converted_bytes = (target_width*target_height*max(4, Image.getmodebands(mode))
                           if mode is not None and mode != opened.mode else 0)
        # RawEncode requires at least one complete scanline, but no whole output.
        chunk_bytes = max(target_width*4, min(65536, output_bytes))
        metadata = metadata_bytes(layout)
        allocate = getattr(services, 'output_buffer', None)
        output_window = output_bytes + chunk_bytes if allocate is not None else 3 * output_bytes + chunk_bytes
        peak = source_bytes + resized_bytes + converted_bytes + output_window + metadata
        if max(source_bytes, output_bytes) > bounds.max_row_bytes or peak > bounds.max_batch_bytes:
            raise DataflowError('BUDGET_EXCEEDED', 'Image decode/conversion copies exceed original batch budget')
        call = getattr(reader, '_shared_frame_call', None)
        if call is None:
            admit_workspace(peak, bounds, resident_bytes=stage_resident_bytes(getattr(services, 'assignment', None)))
        else:
            call(admit_workspace, peak, bounds)
        opened.load()
        image, temporary, output = opened, [], None
        try:
            if image.size != (target_width, target_height):
                image = image.resize((target_width, target_height), resample=Image.Resampling.BILINEAR)
                temporary.append(image)
            if mode is not None and image.mode != mode:
                image = image.convert(mode)
                temporary.append(image)
            if allocate is None:
                # Standalone readers have no Worker transport. Their existing
                # ordinary Record path keeps its admitted owned ndarray copy.
                import numpy as np
                return {'image': np.array(image, copy=True), **({'path': included_path} if included_path is not None else {})}
            output = allocate(output_bytes, alignment=1, deadline_ms=bounds.timeout_ms)
            encoder = Image._getencoder(image.mode, 'raw', 'L' if image.mode == '1' else image.mode)
            encoding_error = None
            try:
                encoder.setimage(image.im, (0, 0) + image.size)
                offset = 0
                while True:
                    services.check_stop()
                    consumed, status, chunk = encoder.encode(chunk_bytes)
                    if len(chunk) > chunk_bytes or offset + len(chunk) > output_bytes:
                        raise DataflowError('INVALID_CONTRACT', 'Image raw encoder exceeded its original output extent')
                    output.buffer[offset:offset+len(chunk)] = chunk
                    offset += len(chunk)
                    del chunk
                    if status:
                        if status < 0:
                            raise OSError('Image raw encoder failed: ' + str(status))
                        break
                    if consumed == 0:
                        raise DataflowError('INVALID_CONTRACT', 'Image raw encoder made no progress')
                if offset != output_bytes:
                    raise DataflowError('INVALID_CONTRACT', 'Image raw encoder omitted original pixel bytes')
            except BaseException as error:
                encoding_error = error
                raise
            finally:
                try:
                    encoder.cleanup()
                except BaseException as cleanup:
                    if encoding_error is None:
                        raise
                    encoding_error.add_note('Image encoder cleanup failed: ' + type(cleanup).__name__)
            block = output.seal(layout)
            from ..contracts.dataflow import BufferRowRef
            return BufferRowRef(block, 0)
        except BaseException as error:
            if output is not None:
                try:
                    output.close()
                except BaseException as cleanup:
                    error.add_note('Image output cleanup failed: ' + type(cleanup).__name__)
            raise
        finally:
            for image in reversed(temporary):
                image.close()
