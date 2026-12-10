"""Read actual bounded cut material while its original owner still holds it."""


def read_prepared_image(run, fact, bounds):
    from demiflow.execution.storage.state_artifacts import StateArtifacts
    from demiflow.execution.contracts.dataflow_codec import decode_wire_document
    carrier = StateArtifacts(run).read(fact['prepared']['state']['dataflow-cut-v3'])
    return decode_wire_document(carrier['image'], type_name='RecoveryImage', bounds=bounds)


def kernel_trace(image, *, store, bounds):
    from demiflow.execution.contracts import state_codec
    from demiflow.execution.storage.streams import read_kernel_image
    states, outputs = [], {}
    for contribution in image.contributions:
        for occurrence, ref in contribution.operator_states.items():
            if ref.media_type not in (state_codec.PACK_MEDIA, 'application/x-demiflow-kernel-image-v3'):
                continue
            work = image.cut.work_specs[contribution.work_id]
            raw = read_kernel_image(store, ref, bounds, occurrence=occurrence, partition=work.partition_id)
            value = state_codec.loads(raw, max_bytes=bounds.max_state_bytes)
            outputs[occurrence] = value['output_cursor']
            if value['state'] is not None:
                states.append((occurrence, value['state']))
    return {'states': states, 'outputs': outputs, 'final': image.cut.final, 'image': image}


def observe_acked_images(monkeypatch, observe=None):
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    original = DataflowExecution._finish_publication
    images = []

    def capture(execution, image):
        run = execution._action.context
        fact = run.journal.execution_commit(image.commit_id)
        assert fact['status'] == 'acked'
        saved = read_prepared_image(run, fact, execution._bounds)
        assert saved == image and len(images) < 128
        images.append(image)
        if observe is not None:
            observe(execution, image)
        return original(execution, image)

    monkeypatch.setattr(DataflowExecution, '_finish_publication', capture)
    return images
