# Improved FEATUREEXTACK validation

`SQLServerConnection.processFeatureExtAck` now rejects negative feature-data
lengths through the existing invalid-TDS error path. It reads feature bodies in
chunks of at most 4,096 bytes, growing the accumulated buffer only after each
successful read rather than allocating the full declared length up front.

Valid acknowledgements spanning multiple TDS packets retain their existing
feature-specific processing. Truncated bodies use the reader's existing error
handling.

This improves initial allocation behavior; it does not impose a total feature-size
limit. Buffer growth and the final contiguous copy add memory/copying overhead.

`FeatureExtAckTest` covers negative lengths, bounded initial reads for large
declared lengths, truncated bodies, empty acknowledgements, and valid multi-packet
bodies followed by another feature. Session-recovery cases also assert stored
state byte-for-byte across chunk and packet boundaries.
