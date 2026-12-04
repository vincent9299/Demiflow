"""Drive a co-located, sealed fixed-source key exclusion with ordinary worker credits and cuts."""
from ..contracts.dataflow_errors import DataflowError
from ..contracts.relational_region import KEY_BATCH_ARROW_SUFFIX, fixed_key_inputs
from ..kernels.lance_keys import fixed_key_projection, bind_fixed_key_kernel


class FixedKeyExclusion:
    @classmethod
    def open(cls, runner):
        executor = runner.e
        stage = next((s for s in executor.assignment.stages if s.stage_id.endswith(KEY_BATCH_ARROW_SUFFIX)), None)
        if stage is None:
            return None
        shape = fixed_key_inputs(executor._graph)
        if not shape or set(shape) != set(executor._node_specs):
            raise DataflowError('INCOMPATIBLE_HISTORY', 'fixed key stage differs from the sealed graph')
        left, right, _, exclude, _ = shape
        splits = {s.source_id: s.split_id for s in executor.source_splits}
        if len(splits) != 2 or set(splits) != {left, right}:
            raise DataflowError('INCOMPATIBLE_HISTORY', 'fixed key stage requires its original splits')
        spec = executor._node_specs[exclude].kernel
        field = fixed_key_projection(spec)
        owner = cls(shape, splits, {}, None)
        runner._fixed_key_exclusion = owner
        for occ, split in splits.items():
            owner.scans[occ] = executor._readers[split].pinned_keys(field, positions=occ == left)
        owner.algorithm = bind_fixed_key_kernel(spec, executor._finite_services,
                                                left=owner.scans[left], right=owner.scans[right])
        if owner.algorithm is None:
            owner.close()
            runner._fixed_key_exclusion = None
            return None
        return owner

    def __init__(self, shape, splits, scans, algorithm):
        self.left, self.right, self.project, self.exclude, self.terminal = shape
        self.splits, self.scans, self.algorithm = splits, scans, algorithm
        self.selection = None

    def step(self, runner):
        if self.terminal in runner._finished:
            return 0
        runner.services.check_stop()
        if self.scans:
            source = next(iter(self.scans))
            if not runner._before_source_read():
                return 0
            available_rows, available_bytes = runner._source_window.available()
            rows = min(runner.bounds.max_output_rows, available_rows)
            size = min(runner.bounds.max_batch_bytes, available_bytes)
            if not runner._source_overlap:
                rows = min(rows, runner._source_quantum - runner._source_rows_since_cut)
            if rows < 1 or size <= 0:
                runner._paused = True
                runner._flush_metrics()
                return 1
            step = self.scans[source].advance(rows, size)
            if step is None:
                # EOF does not close the scan's original native cursor.
                # Keep it in this owner until its actual close succeeds.
                self.scans[source].close()
                del self.scans[source]
                runner._finish_source_split(self.splits[source], source)
                if source == self.right:
                    self.finish_node(runner, self.project)
                return 1
            new, count, charged = step
            runner._source_window.accept_slice(count, charged)
            runner._frame_metadata_bytes = None
            outputs = runner._next_metric(source, 'rows_output', count)
            if runner._track_input_progress:
                runner._next_metric(self.exclude, 'rows_input', count)
            projected = None
            if source == self.right:
                projected = runner._next_metric(self.project, 'rows_output', count)
                if runner._track_input_progress:
                    runner._next_metric(self.project, 'rows_input', count)
            if new is not None:
                self.algorithm.push('left' if source == self.left else 'right', *new)
            runner._metrics[source]['rows_output'] = outputs
            runner._note_input(self.exclude, count)
            runner._dirty_metrics.update((source, self.exclude))
            if source == self.right:
                runner._note_input(self.project, count)
                runner._metrics[self.project]['rows_output'] = projected
                runner._dirty_metrics.add(self.project)
            runner._source_rows_since_cut += count
            if not runner._source_overlap and runner._source_rows_since_cut >= runner._source_quantum:
                runner._source_checkpoint_paused = True
                runner._paused = True
                runner._flush_metrics()
            return 1
        if self.selection is None:
            self.selection = self.algorithm.finish(skip=runner._terminal_rows)
        selected = next(self.selection, None)
        if selected is None:
            self.finish_node(runner, self.exclude)
            self.finish_node(runner, self.terminal)
            return 1
        positions, table, version = selected
        outputs = runner._next_metric(self.exclude, 'rows_output', table.num_rows)
        start = 0
        source_split = next(s for s in runner._source_splits
                            if s.split_id == self.splits[self.left])
        producer = runner.e._node_specs[self.exclude]
        for batch in table.to_batches():
            runner._accept_arrow_result(self.terminal, batch, positions=positions.slice(start,batch.num_rows),
                producer=producer, source_split=source_split, version=version)
            start += batch.num_rows
        runner._metrics[self.exclude]['rows_output'] = outputs
        runner._dirty_metrics.add(self.exclude)
        return 1

    def close(self):
        """Keep failed scan/selection owners reachable for the original retry."""
        failures = []
        for source, scan in tuple(self.scans.items()):
            try:
                if scan is not None:
                    scan.close()
            except BaseException as error:
                failures.append(error)
            else:
                del self.scans[source]
        if self.selection is not None:
            try:
                self.selection.close()
            except BaseException as error:
                failures.append(error)
            else:
                self.selection = None
        # The selected iterator borrows the algorithm's keys and payload.
        # A stop request or failed generator close cannot release them early.
        if self.selection is None and self.algorithm is not None:
            try:
                self.algorithm.close()
            except BaseException as error:
                failures.append(error)
            else:
                self.algorithm = None
        if len(failures) == 1:
            raise failures[0]
        if failures:
            raise BaseExceptionGroup('Original fixed-key owners have not all closed', failures)

    def finish_node(self, runner, occurrence):
        runner._finished_ports.update(e.edge_id for e in runner._incoming.get(occurrence, ()))
        runner._finish_node(occurrence)
