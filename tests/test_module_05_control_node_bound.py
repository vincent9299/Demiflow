"""Source cursor node count keeps the same complete byte grammar."""
from dataclasses import replace
from demiflow.data.sources import RangeSource
from demiflow.execution.contracts.dataflow import SourceCursor,ArtifactRef
from demiflow.execution.sources.chunk_metadata import source_control_node_bound,source_chunk_metadata_bounds,validate_source_chunk_metadata
from test_module_05_native_followthrough import fixture


def test_actual_complete_cursor_refs_use_nodes_independently_of_string_width():
    snapshot,split,services=fixture(RangeSource(3))
    limit=source_control_node_bound(snapshot,split,bounds=services.bounds)
    wide=ArtifactRef('f'*64,2**63-1,'s'*128,'\x01'*1024,'\x01'*256)
    cursor=SourceCursor(split.split_id,{'next':2**63-1},2**63-1,False,wide,(wide,))
    validate_source_chunk_metadata(snapshot,split,cursor,None,bounds=services.bounds)
    from demiflow.execution.contracts.dataflow_codec import _Projection,_dto
    projection=_Projection(services.bounds,emit=False,exact_only=True)
    projection.field(cursor,_dto('SourceCursor'),1)
    assert projection.nodes<=limit
    assert projection.size<=source_chunk_metadata_bounds(snapshot,split,bounds=services.bounds)[0]
    assert limit<32  # The actual cursor grammar, including both complete refs.
    assert source_control_node_bound(replace(snapshot,kind='unknown'),split,bounds=services.bounds) is None
