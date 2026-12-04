"""Small declared document content through ordinary write and map contracts."""
from demiflow.collect import DocumentLibraryTarget, ReadDocumentReceipt

LIMITS = dict(memory_bytes=256*1024**2, max_row_bytes=8192, max_batch_bytes=65536)


def document_rows(graph, library, *, output='receipt', batch_rows=1, when=None,
                  max_bytes=4096, max_document_bytes=4096):
    """Keep the original row, a selected-member material ref and actual receipt."""
    return graph.write(DocumentLibraryTarget(library, 'request', batch_rows=batch_rows,
        max_bytes=max_bytes, max_document_bytes=max_document_bytes, max_receipt_bytes=2048,
        index_cache_mb=1), mode='write', commit_scope='batch', when=when,
        output_ref=output + '_ref').map(ReadDocumentReceipt(column=output + '_ref',
            output=output, max_receipt_bytes=2048))
