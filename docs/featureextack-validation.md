# Improved FEATUREEXTACK validation

`SQLServerConnection.processFeatureExtAck` validates feature-specific sizes before
body allocation. Negative and unsupported lengths use the invalid-TDS error path.

| Acknowledgement | Supported size |
| --- | --- |
| FEDAUTH, without a PRELOGIN nonce | 0 bytes |
| Data classification, supported versions | 2 bytes |
| UTF-8, DNS caching, vector, JSON, user agent, enhanced routing | 1 byte |
| Column encryption | 1-512 bytes: version plus optional BYTE-length-prefixed UTF-16 enclave type |
| Session recovery | Parsed one state at a time; each state is at most 65,535 bytes and must fit the remaining feature body |

`TDSReader.readBoundedBytes` checks the field limit, then verifies that its bytes
exist within the current logical TDS message before allocating the result array.
It preserves streaming mode and permits fields spanning multiple packets, but
never borrows bytes from the next message.

Session recovery no longer accumulates the whole feature body. Its nested headers
and lengths are validated before each bounded value read. No arbitrary global
feature-size cap or 4 KiB accumulation buffer is introduced.

Tests cover length boundaries, truncation, message boundaries, streaming-mode
preservation, and byte-for-byte session-state preservation followed by another
feature.

Protocol references: [FEATUREEXTACK](https://learn.microsoft.com/openspecs/windows_protocols/ms-tds/2eb82f8e-11f0-46dc-b42d-27302fa4701a)
and [SESSIONSTATE](https://learn.microsoft.com/openspecs/windows_protocols/ms-tds/626fbe19-f356-4599-ba17-c70f44005106).
