"""Original sealed channel membership, shared by capture and exchange proof."""
from ..contracts.dataflow_errors import DataflowError


def exchange_stream_targets(spec, producer_partition):
    """Return reachable sealed targets; forward pairs equal member ordinals."""
    if producer_partition not in spec.producer_partitions:
        raise DataflowError('FENCED', 'Stream producer is not a sealed channel member')
    if spec.routing == 'forward':
        if len(spec.producer_partitions) != len(spec.consumer_partitions):
            raise DataflowError('INVALID_CONTRACT', 'Forward stream membership is not one to one')
        return (spec.consumer_partitions[spec.producer_partitions.index(producer_partition)],)
    return spec.consumer_partitions


def exchange_stream_producers(spec, target_partition):
    """Return real sealed upstreams, without inventing impossible forward gaps."""
    if target_partition not in spec.consumer_partitions:
        raise DataflowError('FENCED', 'Stream consumer is not a sealed channel member')
    if spec.routing == 'forward':
        if len(spec.producer_partitions) != len(spec.consumer_partitions):
            raise DataflowError('INVALID_CONTRACT', 'Forward stream membership is not one to one')
        return (spec.producer_partitions[spec.consumer_partitions.index(target_partition)],)
    return spec.producer_partitions
