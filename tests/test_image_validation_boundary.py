"""Image content proofs cannot bypass original file or publication authority."""

import io
import shutil

from PIL import Image
import pytest

from demiflow.execution.contracts.recovery_contract import RecoveryContractError
from demiflow.execution.operator_bindings.image_validation import ImageValidator
from demiflow.execution.operator_bindings.dataflow_model_media import BoundOutputImageWriter
from demiflow.execution.outputs.object_sink import ObjectSink
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.storage.temporary_bytes import owned_temporary_bytes
from demiflow.objects import ObjectRef
from demiflow.operator_llm.media import image_decode_policy, media_limits


OPTIONS = {'timeout_s': 10, 'limits': {'max_image_bytes': 4096, 'max_pixels': 64}}


def png(size=4):
    with io.BytesIO() as output, Image.new('RGB', (size, size), 'red') as picture:
        picture.save(output, format='PNG')
        return output.getvalue()


def scope(run, raw):
    return owned_temporary_bytes(run, raw, max_bytes=4096,
                                 metadata_file_bytes=32768, max_metadata_files=2)


def store_received(sink, raw, options):
    # This fixture binds real original resources, while domain code receives
    # only their narrow callables. Driver grant admission is tested separately.
    action, run = sink.action, sink.run
    validator = getattr(action, '_test_image_validator', None)
    if validator is None:
        validator = action._test_image_validator = ImageValidator()
    limits = media_limits(options)
    writer = BoundOutputImageWriter(options=options,
        policy=image_decode_policy(limits, memory_bytes=run.limits['max_rss_bytes'],
                                   timeout_s=options['timeout_s']),
        validator=validator,
        temporary_bytes=lambda raw, **kw: owned_temporary_bytes(run, raw, **kw),
        persist_received=run.persist_admitted_effect,
        publish_received=lambda raw: sink.stage(raw, admitted=True))
    return writer.store_image(raw, options)


def test_metadata_is_reserved_before_files_and_released_only_after_removal(tmp_path):
    with RunContext.start(tmp_path / 'run') as run:
        with scope(run, b'body') as owned:
            assert run.journal.storage_usage() == 4
            first, second = owned.directory / 'first', owned.directory / 'second'
            owned.allocate_metadata(first)
            owned.allocate_metadata(second)
            assert not first.exists() and not second.exists()
            assert run.journal.storage_usage() == 4 + 2 * 32768
            first.write_bytes(b'actual metadata')
        assert not owned.directory.exists()
        assert run.journal.storage_usage() == 0
        with pytest.raises(RecoveryContractError, match='scope'):
            owned.allocate_metadata(owned.directory / 'late')


@pytest.mark.parametrize('kind', ['outside', 'parent', 'encoded', 'duplicate', 'third', 'symlink'])
def test_metadata_cannot_escape_bounded_original_scope(tmp_path, kind):
    foreign = tmp_path / 'foreign'
    foreign.mkdir()
    (foreign / 'keep').write_bytes(b'preserved')
    with RunContext.start(tmp_path / 'run') as run:
        with scope(run, b'body') as owned:
            path = owned.directory / 'metadata'
            if kind == 'outside':
                path = foreign / 'new'
            elif kind == 'parent':
                path = owned.directory / '..' / 'new'
            elif kind == 'encoded':
                path = owned.directory / 'encoded'
            elif kind == 'duplicate':
                owned.allocate_metadata(path)
            elif kind == 'third':
                owned.allocate_metadata(owned.directory / 'one')
                owned.allocate_metadata(owned.directory / 'two')
            else:
                (owned.directory / 'link').symlink_to(foreign, target_is_directory=True)
                path = owned.directory / 'link' / 'new'
            held = run.journal.storage_usage()
            with pytest.raises(RecoveryContractError):
                owned.allocate_metadata(path)
            assert run.journal.storage_usage() == held
        assert run.journal.storage_usage() == 0
    assert list(foreign.iterdir()) == [foreign / 'keep']
    assert (foreign / 'keep').read_bytes() == b'preserved'


def test_failed_physical_cleanup_cannot_refund_scratch(tmp_path, monkeypatch):
    import demiflow.execution.storage.temporary_bytes as module
    with RunContext.start(tmp_path / 'run') as run:
        def unavailable(_cls, _path, **kwargs):
            raise PermissionError('controlled cleanup failure')
        monkeypatch.setattr(module.tempfile.TemporaryDirectory, '_rmtree', classmethod(unavailable))
        with pytest.raises(RecoveryContractError, match='has not removed'):
            with scope(run, b'held') as owned:
                pass
        assert run.journal.storage_usage() == 4
        assert (owned.directory / 'encoded').read_bytes() == b'held'
        monkeypatch.undo()
        shutil.rmtree(owned.directory)
        run.release_temporaries([owned.directory / 'encoded'])
        assert run.journal.storage_usage() == 0


def test_metadata_budget_is_checked_before_decoder_process(tmp_path, monkeypatch):
    import demiflow.collect.image_decode as decoder
    started = []
    monkeypatch.setattr(decoder.subprocess, 'run', lambda *a, **kw: started.append(True))
    with RunContext.start(tmp_path / 'run', limits={'max_scratch_bytes': 16384}) as run:
        with run.action({'kind': 'materialize', 'source': {'fixture': 'image-boundary'}}) as action:
            sink = ObjectSink(action, max_object_bytes=4096)
            with pytest.raises(RecoveryContractError, match='scratch admission'):
                store_received(sink, png(), OPTIONS)
            assert started == [] and run.journal.storage_usage() == 0
            action.complete({'fixture': True})


def test_proof_covers_complete_decoder_policy_and_never_replaces_object_check(tmp_path, monkeypatch):
    import demiflow.collect.image_decode as decoder
    original, calls = decoder.decode_image, []
    def observed(*args, **kwargs):
        calls.append(args[2])
        return original(*args, **kwargs)
    monkeypatch.setattr(decoder, 'decode_image', observed)
    with RunContext.start(tmp_path / 'run') as run:
        with run.action({'kind': 'materialize', 'source': {'fixture': 'image-boundary'}}) as action:
            sink = ObjectSink(action, max_object_bytes=4096)
            raw = png()
            reference = store_received(sink, raw, OPTIONS)
            assert store_received(sink, raw, OPTIONS) == reference and len(calls) == 1
            assert store_received(sink, raw, {**OPTIONS, 'timeout_s': 9}) == reference
            assert len(calls) == 2
            target = sink.root / reference['sha256'][:2] / reference['sha256']
            target.write_bytes(b'x' * len(raw))
            with pytest.raises(RecoveryContractError, match='checksum'):
                store_received(sink, raw, OPTIONS)
            assert len(calls) == 2
            target.write_bytes(raw)
            action.complete({'fixture': True})


def test_changed_pixel_policy_cannot_reuse_success_proof(tmp_path):
    limits = media_limits(OPTIONS)
    with RunContext.start(tmp_path / 'run') as run:
        validator = ImageValidator()
        policy = image_decode_policy(limits, memory_bytes=256 * 1024**2, timeout_s=10)
        validator.validate(png(), limits=limits, policy_factory=lambda: policy,
                           scratch=lambda raw: scope(run, raw))
        with pytest.raises(ValueError):
            validator.validate(png(), limits=limits,
                               policy_factory=lambda: {**policy, 'max_pixels': 1},
                               scratch=lambda raw: scope(run, raw))
        assert run.journal.storage_usage() == 0


@pytest.mark.parametrize('raw,match', [(b'x' * 4097, 'max_image_bytes'),
                                      (b'not pixels', 'identify image'),
                                      (png(16), 'pixels')])
def test_invalid_content_never_publishes_an_object(tmp_path, raw, match):
    with RunContext.start(tmp_path / 'run') as run:
        with run.action({'kind': 'materialize', 'source': {'fixture': 'image-boundary'}}) as action:
            sink = ObjectSink(action, max_object_bytes=4096)
            with pytest.raises(ValueError, match=match):
                store_received(sink, raw, OPTIONS)
            assert not sink.root.exists()
            assert run.journal.storage_usage() == 0
            action.complete({'fixture': True})


def test_received_effect_can_finish_after_cooperative_stop(tmp_path):
    with RunContext.start(tmp_path / 'run') as run:
        with run.action({'kind': 'materialize', 'source': {'fixture': 'image-boundary'}}) as action:
            sink = ObjectSink(action, max_object_bytes=4096)
            def stopped():
                raise RecoveryContractError('controlled cooperative stop')
            run.check_stop_callback = stopped
            try:
                with pytest.raises(RecoveryContractError, match='cooperative stop'):
                    sink.stage(png())
                reference = store_received(sink, png(), OPTIONS)
                assert ObjectRef(**reference).read(max_bytes=4096) == png()
            finally:
                run.check_stop_callback = None
            action.complete({'fixture': True})


def test_decoder_floor_does_not_expand_original_memory_ceiling(tmp_path):
    with RunContext.start(tmp_path / 'run', limits={'max_rss_bytes': 32 * 1024**2}) as run:
        with run.action({'kind': 'materialize', 'source': {'fixture': 'image-boundary'}}) as action:
            sink = ObjectSink(action, max_object_bytes=4096)
            with pytest.raises(RecoveryContractError, match='at least 64 MiB'):
                store_received(sink, png(), OPTIONS)
            assert not (run.directory / 'scratch').exists()
            action.complete({'fixture': True})
