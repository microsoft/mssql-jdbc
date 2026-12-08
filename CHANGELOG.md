# Change Log
All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](http://keepachangelog.com/)

## [14.1.1] Preview Release

### Added

- **Add Adaptive Input Parameter Sizing** [#3071](https://github.com/microsoft/mssql-jdbc/pull/3071)
  - **What was added**: The opt-in `stringParameterDefaultLength` connection property and corresponding DataSource getter and setter, with per-parameter high-water declaration sizing for eligible character and binary inputs.
  - **Who benefits**: Applications seeking more stable RPC parameter declarations as input lengths vary across executions and batch entries.
  - **Impact**: The default remains disabled (`0`). Enforced parameter definitions and usable explicit length hints take precedence. Statements honoring Always Encrypted for parameters bypass adaptive sizing entirely, including plaintext inputs; output parameters, streams, and explicit LONG/LOB types also retain their existing sizing behavior. The configured floor never truncates actual data.
  - **Application action required**: Set a positive `stringParameterDefaultLength` to opt in. Size floors use encoded bytes for `varchar`, UTF-16 code units for `nvarchar`, and bytes for `varbinary`.

### Changed

- **Upgrade Azure SDK and Transitive Jackson Dependencies** [#3081](https://github.com/microsoft/mssql-jdbc/pull/3081)
  - **What was changed**: Upgraded `azure-security-keyvault-keys` to 4.11.3, `azure-identity` to 1.18.7, and `azure-core-http-netty` to 1.16.8, bringing in Jackson databind 2.18.11.
  - **Who benefits**: Applications using the optional Azure SDK integrations.
  - **Impact**: Addresses the reported Jackson databind security advisories through upstream Azure SDK updates without driver-specific Jackson overrides.

- **Improve Federated Authentication Packet Diagnostic Masking** [#3124](https://github.com/microsoft/mssql-jdbc/pull/3124)
  - **What was changed**: Masked access-token payload bytes in FedAuth packet diagnostics, including tokens spanning multiple packets, while retaining packet headers and length fields.
  - **Who benefits**: Applications collecting detailed driver packet traces during Microsoft Entra authentication.
  - **Impact**: Token bytes are replaced with diagnostic placeholders; bytes transmitted to SQL Server and authentication behavior are unchanged.

- **Enhance DataSource Diagnostic Value Filtering** [#3125](https://github.com/microsoft/mssql-jdbc/pull/3125)
  - **What was changed**: Applied shared, case-insensitive credential filtering to DataSource property tracing and JDBC URL parsing, and retained method-only tracing for complete URLs and JNDI References across ordinary, pooled, and XA DataSources.
  - **Who benefits**: Applications collecting detailed driver diagnostics, including those using credential-bearing connection properties.
  - **Impact**: Credential values are omitted from diagnostic records while ordinary properties remain traceable. Stored properties, returned URLs, JNDI reconstruction, connection behavior, and driver-only use without the JNDI module are unchanged.

- **Strengthen Feature Acknowledgement and Session State Validation** [#3129](https://github.com/microsoft/mssql-jdbc/pull/3129)
  - **What was changed**: Validated server-provided feature acknowledgement lengths and feature-specific payload limits before allocation or reading, and checked session state headers, extended lengths, and payload boundaries before copying.
  - **Who benefits**: Applications establishing connections or using idle connection resiliency.
  - **Impact**: Malformed responses are rejected through the existing invalid-TDS error handling; routing acknowledgement behavior is preserved.

- **Avoid Unused Prepared-Handle Cache Keys When Statement Pooling Is Disabled** [#3121](https://github.com/microsoft/mssql-jdbc/pull/3121)
  - **What was changed**: Skipped prepared-handle cache-key allocation and hash calculation for cache lookup and registration when statement pooling is disabled.
  - **Who benefits**: Applications using prepared statements without statement pooling.
  - **Impact**: Reduces unnecessary work without changing enabled-pooling behavior, parsed-SQL caching, or reuse of a statement's own server handle.

### Fixed

- **Fix Always Encrypted Value Normalization** [#3104](https://github.com/microsoft/mssql-jdbc/issues/3104)
  - **What was fixed**: Sized non-Unicode string parameters in encoded bytes, used the database/RPC collation instead of the JVM default charset, normalized decimal/numeric plaintext to 17 bytes, and handled temporal midnight overflow before normalizing to scale 7.
  - **Who benefits**: Applications using Always Encrypted with UTF-8 or DBCS text, non-ASCII `char`/`varchar`, decimal/numeric values, or rounded `datetime2`/`datetimeoffset` values.
  - **Impact**: Prevents ciphertext truncation and text corruption and restores canonical deterministic encryption. Correctly truncates rounded temporal values at the maximum supported date/time.
  - **Application action required**: Existing rows are not rewritten. Re-encrypt readable values written using the old noncanonical representation before relying on deterministic equality with newly written values. Truncated ciphertext or text already lost to charset conversion must be restored from an authoritative source.

- **Fix Stored-Procedure Routing and Typed Values in Direct Execution** [#3083](https://github.com/microsoft/mssql-jdbc/pull/3083)
  - **What was fixed**: Routed stored-procedure calls through typed RPC execution and corrected direct literal handling for numeric targets, temporal values and Calendar time zones, national character types, negative values, adjacent keywords, unset parameters, and generated keys.
  - **Who benefits**: Applications using `prepareMethod=none`, or `scopeTempTablesToConnection` when it selects direct execution.
  - **Impact**: Ordinary supported SQL remains direct. Stored-procedure statements use unprepared RPC under `none` and the normal prepared path under `scopeTempTablesToConnection`; local temporary tables created inside an RPC do not persist after it returns.
  - **Application action required**: Create local temporary tables separately on the connection if they must remain available across calls. Always Encrypted remains unsupported with `prepareMethod=none`.

- **Fall Back to Typed RPC for Parameters That Cannot Be Inlined** [#3086](https://github.com/microsoft/mssql-jdbc/pull/3086)
  - **What was fixed**: Retried client-side unsupported-literal cases, including streams/readers, SQLXML, output parameters, TVPs, and subnormal doubles, through unprepared `sp_executesql` RPC before any direct SQL is submitted.
  - **Who benefits**: Applications using direct execution with parameters requiring typed transport.
  - **Impact**: The statement permanently switches to unprepared RPC without creating a prepared handle. Batches retry before submission, preserving values and avoiding duplicate execution; unrelated SQL errors do not trigger this switch.
  - **Application action required**: Create local temporary tables separately if later calls need them; temporary tables created inside the fallback RPC are scoped to that call, even after rebinding inlineable values.

- **Fix Direct Batch Update Counts and Error Reporting** [#3102](https://github.com/microsoft/mssql-jdbc/pull/3102), [#3114](https://github.com/microsoft/mssql-jdbc/pull/3114)
  - **What was fixed**: Preserved multi-row and zero-row update counts, used JDBC missing-count and failed-entry sentinels, exposed `BatchUpdateException`, and continued response processing to detect later SQL errors and unexpected result sets even after count slots are filled.
  - **Who benefits**: Applications calling `executeBatch()` or `executeLargeBatch()` under `prepareMethod=none`, or `scopeTempTablesToConnection` when it selects direct execution.
  - **Impact**: Direct batches retain combined-script execution. Unexpected result sets, including trailing SELECT results previously ignored, can now cause `BatchUpdateException`. Count attribution for conditional or compound SQL remains positional and may differ from `prepexec`; an exception does not imply earlier changes were rolled back.
  - **Application action required**: Do not include result-producing commands in batches. Manage transaction rollback explicitly when needed, and do not use positional counts from conditional or compound direct batches as a safe basis for retrying individual parameter sets.

- **Preserve Batch Values When Retrying Rejected Cached Prepared Handles** [#3118](https://github.com/microsoft/mssql-jdbc/pull/3118)
  - **What was fixed**: Reloaded the first unexecuted batch entry and rebuilt its parameter definitions when SQL Server rejects a cached prepared handle with error 586 or 8179, including renewed Always Encrypted definitions.
  - **Who benefits**: Applications executing prepared-statement batches with statement pooling enabled.
  - **Impact**: Prevents skipped entries, duplicate values, and silent data corruption during handle-rejection retries; single-statement execution is unchanged.

- **Close Internal Statements in Metadata Queries and FMTONLY Retries** [#3097](https://github.com/microsoft/mssql-jdbc/pull/3097), [#3099](https://github.com/microsoft/mssql-jdbc/pull/3099)
  - **What was fixed**: Closed internal statements on metadata failures and fallback paths, arranged for `getIndexInfo()` statements to close with their returned result sets, and closed replaced FMTONLY statements.
  - **Who benefits**: Applications repeatedly querying metadata on long-lived or pooled physical connections.
  - **Impact**: Prevents statement and reconnect-listener retention while preserving metadata results, fallback behavior, and caller ownership of returned result sets.

- **Release Activity IDs When Worker Threads Terminate** [#3098](https://github.com/microsoft/mssql-jdbc/pull/3098)
  - **What was fixed**: Replaced the global thread-ID activity map with thread-local storage so activity context follows the worker thread's lifetime.
  - **Who benefits**: Applications with frequently replaced worker threads, including connection pools that create and close physical connections on different threads.
  - **Impact**: Prevents stale activity entries from accumulating after thread termination; activity sequencing, explicit cleanup, public APIs, and the TDS wire format are unchanged.

- **Fix Historical `OffsetDateTime` and `DateTimeOffset` Conversion** [#3093](https://github.com/microsoft/mssql-jdbc/pull/3093)
  - **What was fixed**: Corrected `OffsetDateTime` parameter encoding and conversions to and from `DateTimeOffset` for dates before the Gregorian cutover, including nonzero offsets.
  - **Who benefits**: Applications storing historical dates in `datetimeoffset` columns or round-tripping them through `java.time`.
  - **Impact**: Prevents silent date shifts for affected historical values; values on or after 1582-10-15 and existing Timestamp-based `DateTimeOffset` behavior remain unchanged. Direct `OffsetDateTime` binding also stores cutover-gap dates correctly, but the hybrid-calendar `DateTimeOffset` representation still cannot hold UTC dates from 1582-10-05 through 1582-10-14.
  - **Application action required**: Review historical data written through affected conversions for date shifts. Use `OffsetDateTime` binding when writing cutover-gap dates and account for the existing hybrid-calendar limitation when reading them.

- **Expand Direct-Execution Regression Coverage and Quarantine Always Encrypted Cases** [#3091](https://github.com/microsoft/mssql-jdbc/pull/3091), [#3088](https://github.com/microsoft/mssql-jdbc/pull/3088)
  - **What was fixed**: Added `prepareMethod=none` parity and recovery coverage for metadata, errors, warnings, streams, timeouts, and transactions; temporarily disabled only the affected Always Encrypted `none` cases after connection-reset failures.
  - **Who benefits**: Contributors and CI pipelines validating direct-execution behavior.
  - **Impact**: Test-only changes improve regression coverage and isolate unsupported Always Encrypted cases without changing production behavior or disabling other prepare-mode coverage.

### Maintenance

- Updated CodeQL GitHub Actions from 4.38.2 to 4.39.1 [#3078](https://github.com/microsoft/mssql-jdbc/pull/3078).
- Added the previously omitted JAAS configuration fix to the 13.2.0 release notes [#3120](https://github.com/microsoft/mssql-jdbc/pull/3120).

## [14.1.0] Preview Release

### Added

- **Enable Native `uniqueidentifier` Encoding for Bulk Copy** [#3041](https://github.com/microsoft/mssql-jdbc/pull/3041)
  - **What was added**: Eligible GUID columns are sent using the native TDS `uniqueidentifier` representation instead of `CHAR(n)`.
  - **Who benefits**: Applications using Bulk Copy with plaintext `uniqueidentifier` columns.
  - **Impact**: Avoids server-side character-to-GUID conversion while preserving tested GUID input acceptance, declared-precision constraints, encrypted-column handling, and character-destination fallbacks. Invalid GUIDs can now fail on the client instead of the server, so a subsequent `commit()` on a caller-owned transaction can commit earlier work that previously rolled back.
  - **Application action required**: Explicitly roll back caller-owned transactions after GUID conversion failures if earlier work must not be committed; do not rely on a server-side conversion error to trigger rollback. This also applies to eligible batches using `useBulkCopyForBatchInsert=true`.

- **Add Configurable Kerberos Credential Delegation** [#3036](https://github.com/microsoft/mssql-jdbc/pull/3036)
  - **What was added**: The `enableKerberosCredentialDelegation` connection property and corresponding `SQLServerDataSource` getter and setter for `authenticationScheme=JavaKerberos`.
  - **Who benefits**: Applications that require Kerberos delegation for trusted double-hop scenarios.
  - **Impact**: Credential delegation is now disabled by default and must be explicitly enabled with `enableKerberosCredentialDelegation=true`; standard Kerberos authentication is unchanged.
  - **Application action required**: Applications that relied on the previous default delegation behavior must explicitly set `enableKerberosCredentialDelegation=true` through the connection string or `SQLServerDataSource`.

### Changed

- **Strengthen JDBC URL Port and Instance-Name Validation** [#3031](https://github.com/microsoft/mssql-jdbc/pull/3031)
  - **What was changed**: Validated port segments as non-empty numeric values in the range `0–65535` and rejected instance names containing `=`.
  - **Who benefits**: Applications constructing SQL Server JDBC URLs and users diagnosing malformed connection strings.
  - **Impact**: Malformed port and instance-name values now fail early with descriptive driver errors; well-formed URLs are unchanged.

- **Harden Stored-Procedure Parameter Metadata Resolution** [#3033](https://github.com/microsoft/mssql-jdbc/pull/3033)
  - **What was changed**: Normalized and quoted procedure-name parts as identifiers or string literals when constructing internal `sp_sproc_columns` metadata queries.
  - **Who benefits**: Applications using `CallableStatement` parameter metadata and named parameters with qualified, quoted, or special-character procedure names.
  - **Impact**: Makes metadata resolution more predictable and prevents procedure-name text from being interpreted as additional SQL. Applications relying on raw T-SQL fragments in procedure-name parts must migrate to separate procedure calls or explicit SQL batches.
  - **Application action required**: Applications that relied on raw T-SQL fragments or multiple-procedure text in a procedure name must use separate `prepareCall()` calls or execute an explicit SQL batch instead. For parameter metadata and named-parameter resolution, replace single-quoted names such as `{call 'GetEmployee'(?)}` with bare or bracketed names such as `{call GetEmployee(?)}` or `{call [GetEmployee](?)}`.

- **Harden Always Encrypted AAS Attestation Token Validation** [#3042](https://github.com/microsoft/mssql-jdbc/pull/3042)
  - **What was changed**: Validated the attestation token issuer against the configured provider, enforced `exp`/`nbf` lifetime claims with clock skew, and made rejected responses retry-safe before enclave session establishment.
  - **Who benefits**: Applications using Always Encrypted with secure enclaves and Azure Attestation Service.
  - **Impact**: Rejects tokens from a different provider or outside their validity window and prevents cached metadata from bypassing attestation on retry.

- **Upgrade Azure HTTP Netty and Transitive Jackson Dependencies** [#3060](https://github.com/microsoft/mssql-jdbc/pull/3060)
  - **What was changed**: Upgraded `azure-core-http-netty` to 1.16.7 and transitive Jackson dependencies to 2.18.9.
  - **Who benefits**: Applications using the optional Azure SDK integrations.
  - **Impact**: Addresses the reported Jackson vulnerabilities. `netty-codec-dns` remains at 4.1.135.Final pending an upstream Azure or Reactor Netty release.

- **Improve Managed Identity Token Acquisition Error Reporting** [#3061](https://github.com/microsoft/mssql-jdbc/pull/3061)
  - **What was changed**: Added distinct errors for timeout and interruption while acquiring tokens through `ManagedIdentityCredential` or `DefaultAzureCredential`, while preserving the original cause.
  - **Who benefits**: Applications using `ActiveDirectoryManagedIdentity`, `ActiveDirectoryMSI`, or `ActiveDirectoryDefault`.
  - **Impact**: Makes authentication failures easier to diagnose; other credential failures retain the existing behavior.

### Fixed

- **Prevent Silent Loss of Trailing SQL in Bulk Copy Batch Inserts** [#3037](https://github.com/microsoft/mssql-jdbc/pull/3037)
  - **What was fixed**: Detected query hints, additional `VALUES` tuples, and other meaningful SQL after the first values tuple and persistently routed those statements through normal batch execution.
  - **Who benefits**: Applications using `useBulkCopyForBatchInsert=true` with query hints, multi-row inserts, or trailing comments.
  - **Impact**: Preserves the complete SQL statement, update counts, comments, and batch entries while retaining Bulk Copy for supported inserts.

- **Fix `Connection.isValid()` Timeout on Unresponsive Sockets** [#3053](https://github.com/microsoft/mssql-jdbc/pull/3053)
  - **What was fixed**: Temporarily bounded socket reads during validation when `socketTimeout=0` and restored the original network timeout afterward.
  - **Who benefits**: Applications calling `Connection.isValid(int)` on connections whose TCP peer becomes unresponsive.
  - **Impact**: Validation now honors the caller-supplied timeout and returns `false` instead of blocking indefinitely.

- **Restore `acceptsURL()` Rejection of Malformed URLs** [#3063](https://github.com/microsoft/mssql-jdbc/pull/3063)
  - **What was fixed**: Restored `SQLServerDriver.acceptsURL()` returning `false` when URL parsing fails.
  - **Who benefits**: Applications and frameworks using `acceptsURL()` to identify SQL Server JDBC URLs.
  - **Impact**: Preserves established behavior for malformed URLs while `connect()` continues to report the specific parsing error.

- **Fix Always Encrypted GUID Bulk Copy Test in Multi-Server Pipelines** [#3069](https://github.com/microsoft/mssql-jdbc/pull/3069)
  - **What was fixed**: Reused the Always Encrypted connection for ciphertext verification so the test cannot query a different server in multi-server configurations.
  - **Who benefits**: Contributors and CI pipelines running Always Encrypted GUID bulk-copy coverage.
  - **Impact**: Improves test reliability without changing driver behavior or public APIs.

- **Fix Callable Statements with `prepareMethod=none`** [#3070](https://github.com/microsoft/mssql-jdbc/pull/3070)
  - **What was fixed**: Emitted procedure-safe literals for temporal and high-precision or high-scale decimal input parameters during direct stored-procedure execution.
  - **Who benefits**: Applications using `CallableStatement` with `prepareMethod=none`.
  - **Impact**: Prevents SQL Server error 102 for valid temporal and decimal procedure arguments while preserving `CAST(...)` formatting in ordinary expression positions.

- **Fix Non-Unicode String Literals in Direct SQL Execution** [#3076](https://github.com/microsoft/mssql-jdbc/pull/3076)
  - **What was fixed**: Kept character parameters as character values during direct SQL binding when `sendStringParametersAsUnicode=false`, rather than incorrectly formatting them as binary literals.
  - **Who benefits**: Applications using `prepareMethod=none` or direct `scopeTempTablesToConnection` execution with non-Unicode strings.
  - **Impact**: Preserves VARCHAR semantics and correct conversions while leaving binary parameters and normal prepared execution unchanged.

- **Validate PLP Payload Lengths and Preserve Stream Accounting** [#3077](https://github.com/microsoft/mssql-jdbc/pull/3077)
  - **What was fixed**: Validated declared and accumulated PLP lengths against `Integer.MAX_VALUE`, required known totals to match, and preserved accounting across `mark()` and `reset()`.
  - **Who benefits**: Applications reading large character, binary, and XML values through TDS PLP streams.
  - **Impact**: Rejects invalid or overflowing payload lengths through the standard invalid-TDS error path without changing normal LOB allocation behavior.

- **Correct Spelling in JDBC Error Messages** [#3051](https://github.com/microsoft/mssql-jdbc/pull/3051)
  - **What was fixed**: Corrected `occured` to `occurred` in a fine-level log message and the AAS JWT error resource.
  - **Who benefits**: Users and tools that read driver diagnostics.
  - **Impact**: Documentation and message-only correction with no runtime behavior change.

- **Parameterize the Database Compatibility-Level Query** [#3062](https://github.com/microsoft/mssql-jdbc/pull/3062)
  - **What was fixed**: Bound the current catalog name with a `PreparedStatement` and closed the statement and result set with try-with-resources.
  - **Who benefits**: Applications querying database compatibility metadata, including catalogs containing quotes.
  - **Impact**: Handles catalog names consistently and avoids composing the catalog name into query text.

## [13.6.0] Stable Release

### Added

- **Add FLOAT16 Vector Version Negotiation to the TVP Write Path** [#2997](https://github.com/microsoft/mssql-jdbc/pull/2997)
  - **What was added**: Negotiated vector-version validation before writing VECTOR column metadata for table-valued parameters.
  - **Who benefits**: Applications sending vector columns through table-valued parameters.
  - **Impact**: Rejects all vectors on version 0 and FLOAT16 vectors on version 1 before data is written to the wire, with a clear driver error.

- **Port Legacy FX Non-AE Test Scenarios to JUnit** [#3008](https://github.com/microsoft/mssql-jdbc/pull/3008)
  - **What was added**: Forty-eight `legacyFx`-tagged JUnit tests covering previously unported non-Always-Encrypted functional scenarios.
  - **Who benefits**: Contributors and CI validation pipelines.
  - **Impact**: Improves regression coverage while advancing retirement of the legacy FX test suite.

- **Add Cross-Driver Connection String Aliases for Unification** [#3011](https://github.com/microsoft/mssql-jdbc/pull/3011)
  - **What was added**: Case-insensitive aliases for `uid`, `trusted_connection`, `app`, `connectTimeout`, `columnEncryption`, and `quotedId`, mapped to their canonical JDBC properties.
  - **Who benefits**: Applications sharing connection-string configuration across Microsoft data drivers.
  - **Impact**: Improves portability while preserving all existing JDBC property names and aliases.

- **Add getCurrentApplicationName to PerformanceLogCallback** [#3018](https://github.com/microsoft/mssql-jdbc/pull/3018)
  - **What was added**: A default `getCurrentApplicationName()` method that exposes the publishing connection's `applicationName` to performance callbacks.
  - **Who benefits**: Applications using connection pools and performance-event correlation.
  - **Impact**: Allows events to be associated with a pool or application without breaking existing callback implementations.

### Changed

- **Optimize MONEY, DECIMAL, and String Processing in the ResultSet Read Path** [#2991](https://github.com/microsoft/mssql-jdbc/pull/2991)
  - **What was changed**: Removed intermediate allocations from `MONEY`/`SMALLMONEY` decoding, common `BigDecimal` encoding, short synchronous string reads, and NBCROW initialization.
  - **Who benefits**: Applications reading high-volume or wide result sets.
  - **Impact**: Reduces garbage-collection pressure and improves throughput while preserving decoded values and existing fallback behavior.

- **Validate Reflective Class Names for Connection Properties** [#3004](https://github.com/microsoft/mssql-jdbc/pull/3004)
  - **What was changed**: Added Java binary class-name validation before reflectively loading classes specified by properties such as `socketFactoryClass` and `accessTokenCallbackClass`.
  - **Who benefits**: Applications configuring custom callback, socket-factory, or related reflective classes.
  - **Impact**: Malformed class names now fail early with a dedicated driver error instead of producing confusing reflective-loading failures.

- **Update Vector Tests for Server-Side FLOAT16/FLOAT32 Conversion** [#3005](https://github.com/microsoft/mssql-jdbc/pull/3005)
  - **What was changed**: Updated and expanded vector tests for implicit and explicit conversion between FLOAT16 and FLOAT32 vector subtypes.
  - **Who benefits**: Contributors validating vector interoperability against servers supporting vector version 2.
  - **Impact**: Covers assignments, casts, conversions, bulk copy, routines, precision loss, nulls, and dimension mismatch behavior.

- **Adjust License File to Enable GitHub Detection** [#3010](https://github.com/microsoft/mssql-jdbc/pull/3010)
  - **What was changed**: Normalized the MIT license text formatting.
  - **Who benefits**: Repository users and automated tooling.
  - **Impact**: Enables GitHub to detect and display the repository license; there is no runtime impact.

- **Suppress CodeQL False Positive for Protocol-Mandated MD5** [#3014](https://github.com/microsoft/mssql-jdbc/pull/3014)
  - **What was changed**: Documented and suppressed the CodeQL `SM05136` finding for MD5 used by NTLM channel binding as required by MS-NLMP.
  - **Who benefits**: Contributors and security-scanning pipelines.
  - **Impact**: Reduces false-positive security findings without changing authentication behavior.

- **Remove the Legacy sqljdbc_xa.dll Distribution** [#3017](https://github.com/microsoft/mssql-jdbc/pull/3017)
  - **What was changed**: Removed references to and distribution of the legacy server-side `sqljdbc_xa.dll` and updated XA setup guidance.
  - **Who benefits**: Applications using supported SQL Server versions and maintainers of XA deployments.
  - **Impact**: XA now relies on the built-in procedures in SQL Server 2017 CU16 and later, enabled with `sp_sqljdbc_xa_install`.

- **Cache sp_columns_170 Availability Per Connection in getColumns()** [#3019](https://github.com/microsoft/mssql-jdbc/pull/3019)
  - **What was changed**: Cached `sp_columns_170` availability as a per-connection tri-state and refined fallback handling.
  - **Who benefits**: Applications repeatedly calling `getColumns()`, especially on SQL Server versions earlier than 2025.
  - **Impact**: Avoids one failed procedure call per metadata request on unsupported servers while retaining `sp_columns_100` fallback behavior.

- **Enhance Table-Name Validation for Bulk Copy and Batch Insert** [#3020](https://github.com/microsoft/mssql-jdbc/pull/3020)
  - **What was changed**: Added multi-part identifier escaping before destination table names are embedded in Bulk Copy and `useBulkCopyForBatchInsert` SQL.
  - **Who benefits**: Applications using Bulk Copy or the PreparedStatement bulk-copy batch path.
  - **Impact**: Valid identifiers remain supported while adversarial or malformed table-name input fails safely.

- **Bump BouncyCastle to 1.84 and Pin azure-core-http-netty to 1.16.6** [#3021](https://github.com/microsoft/mssql-jdbc/pull/3021)
  - **What was changed**: Upgraded BouncyCastle from 1.79 to 1.84 and pinned `azure-core-http-netty` to 1.16.6.
  - **Who benefits**: Users of optional BouncyCastle and Azure SDK integrations.
  - **Impact**: Resolves Component Governance CVEs and selects patched Netty 4.1.137.Final without API or behavior changes.

- **Pin GitHub Actions to Full-Length Commit SHAs** [#3022](https://github.com/microsoft/mssql-jdbc/pull/3022)
  - **What was changed**: Replaced mutable action tags with full commit SHAs and configured a seven-day Dependabot cooldown for GitHub Actions.
  - **Who benefits**: Contributors and CI maintainers.
  - **Impact**: Improves CI supply-chain security and reproducibility without changing action behavior.

- **Make setObject scaleOrLength an Advisory Hint** [#3026](https://github.com/microsoft/mssql-jdbc/pull/3026)
  - **What was changed**: Character and binary `setObject(..., scaleOrLength)` hints now widen when too small; non-positive hints are ignored. `defineParameterType()` remains enforced.
  - **Who benefits**: Applications that pass string or binary length values to `setObject()`.
  - **Impact**: Restores compatibility by preventing hint-related failures or truncation and validates byte-counted `varchar`/`char` lengths in server units.

- **Update GitHub Actions Dependencies** [#3027](https://github.com/microsoft/mssql-jdbc/pull/3027)
  - **What was changed**: Updated `actions/checkout` from 4.4.0 to 7.0.1 and `github/codeql-action` from 3.37.8 to 4.37.7.
  - **Who benefits**: Contributors and CI maintainers.
  - **Impact**: Keeps the repository's GitHub Actions dependencies current.

- **Revert DateTimeOffset Deprecation for GA Compatibility** [#3035](https://github.com/microsoft/mssql-jdbc/pull/3035)
  - **What was changed**: Restored `microsoft.sql.DateTimeOffset` and the existing `getDateTimeOffset()`, `setDateTimeOffset()`, and `updateDateTimeOffset()` APIs as non-deprecated, and removed the driver-specific `OffsetDateTime` APIs introduced in the 13.5.0 preview.
  - **Who benefits**: Existing applications that depend on the Microsoft-specific type and established `datetimeoffset` handling in prepared statements, callable statements, result sets, bulk copy, Always Encrypted, and metadata.
  - **Impact**: Preserves the established public API and prevents GA compatibility changes for applications expecting `microsoft.sql.DateTimeOffset` rather than `OffsetDateTime` or `TIMESTAMP_WITH_TIMEZONE`. Standard JDBC `getObject(..., OffsetDateTime.class)` support and existing conversions remain available.
  - **Note**: Migration toward `OffsetDateTime` will be reconsidered in the next preview release with a dedicated compatibility and migration plan.

### Fixed

- **Fix Closed-Statement NullPointerException in buildParamTypeDefinitions** [#2995](https://github.com/microsoft/mssql-jdbc/pull/2995)
  - **What was fixed**: Checked the statement's closed state before accessing a null parameter array in `buildParamTypeDefinitions()`.
  - **Who benefits**: Applications that invoke parameter-related methods after a prepared or callable statement is closed.
  - **Impact**: Produces the standard closed-statement `SQLServerException` instead of a `NullPointerException`.

- **Return an Empty ResultSet When No Generated Key Exists** [#3002](https://github.com/microsoft/mssql-jdbc/pull/3002)
  - **What was fixed**: Filtered the null `SCOPE_IDENTITY()` row returned after inserting into a table without generated keys.
  - **Who benefits**: Applications calling `getGeneratedKeys()` for inserts into tables without an identity column.
  - **Impact**: Returns an empty `ResultSet` instead of a one-row result containing `NULL`.

- **Recover from Failed Cached Managed Identity Credentials** [#3003](https://github.com/microsoft/mssql-jdbc/pull/3003)
  - **What was fixed**: Evicted a failed cached `ManagedIdentityCredential` or `DefaultAzureCredential` after token acquisition errors or empty results.
  - **Who benefits**: Applications using `ActiveDirectoryManagedIdentity` or `ActiveDirectoryDefault`, especially with connection pools.
  - **Impact**: Allows subsequent authentication attempts to build a fresh credential and recover without restarting the JVM.

## [13.5.1] Preview Release

### Added

- **Add tls-unique Channel Binding Support for Kerberos and NTLM** [#2977](https://github.com/microsoft/mssql-jdbc/pull/2977)
  - **What was added**: tls-unique channel binding support for Kerberos and NTLM authentication flows.
  - **Who benefits**: Applications using integrated Kerberos or NTLM authentication that require channel binding for enhanced protection against relay attacks.
  - **Impact**: Strengthens authentication security by binding the authentication exchange to the underlying TLS channel.
  - **Note**: This feature depends on a JDK API to retrieve the TLS channel binding token that is not yet available in current OpenJDK builds. It will become functional on a future OpenJDK build once that API ships — a change our team is actively contributing upstream to OpenJDK.

- **Introduce Parameter Length Hints via defineParameterType and setObject** [#2960](https://github.com/microsoft/mssql-jdbc/pull/2960)
  - **What was added**: New parameter length hints that can be supplied through `defineParameterType` and `setObject` to inform the driver of expected parameter sizes.
  - **Who benefits**: Applications executing parameterized `varchar`/`nvarchar` statements against the server, particularly under high concurrency or large result sets.
  - **Impact**: Improves performance by reducing server-side memory grants. Without a length hint the driver defaults string parameters to the maximum declared size (4000 for `nvarchar`, 8000 for `varchar`), which inflates the query's memory grant; specifying a sensible length via the new APIs lets the server size the grant to the actual data, reducing memory pressure and improving throughput. Default behavior is unchanged when no length is specified.

- **Add Nanosecond Granularity Option to PerformanceLogCallback** [#2944](https://github.com/microsoft/mssql-jdbc/pull/2944)
  - **What was added**: An option to report timing in the `PerformanceLogCallback` with nanosecond granularity.
  - **Who benefits**: Applications and tools performing fine-grained performance instrumentation of driver operations.
  - **Impact**: Enables higher-resolution performance measurements while preserving existing millisecond behavior by default.

- **Introduce getCurrentUserSql and getCurrentStatementType in PerformanceLogCallback** [#2965](https://github.com/microsoft/mssql-jdbc/pull/2965)
  - **What was added**: New `getCurrentUserSql()` and `getCurrentStatementType()` accessors on the `PerformanceLogCallback`.
  - **Who benefits**: Applications correlating performance telemetry with the executing SQL text and statement type.
  - **Impact**: Provides richer context for performance logging without affecting runtime behavior.

- **Add Copilot Prompts and AI Agent Guidelines for Developer Workflows** [#2942](https://github.com/microsoft/mssql-jdbc/pull/2942)
  - **What was added**: Reusable Copilot prompts and AI agent guidelines for common maintainer and contributor workflows.
  - **Who benefits**: Contributors and maintainers working in the repository.
  - **Impact**: Improves developer productivity and consistency; no runtime impact.

- **FX-to-JUnit Migration Tests with Parallelization Tags** [#2938](https://github.com/microsoft/mssql-jdbc/pull/2938)
  - **What was added**: Migrated FX test scenarios to JUnit 5 with parallelization tags.
  - **Who benefits**: Contributors and CI validation pipelines.
  - **Impact**: Advances FX test retirement and improves test parallelization.

- **Enable Vector float16 Tests to Run on AzureDB** [#2985](https://github.com/microsoft/mssql-jdbc/pull/2985)
  - **What was added**: Enabled vector(float16) tests to run on Azure SQL Database.
  - **Who benefits**: Contributors and CI validation pipelines.
  - **Impact**: Extends test coverage for vector(float16) scenarios on AzureDB.

### Behavior Changes

- **setObject parameter-length validation now throws instead of truncating silently** [#2960](https://github.com/microsoft/mssql-jdbc/pull/2960)
  - **What changed**: The `setObject` overload that accepts a parameter length now validates the specified length against the actual parameter length.
  - **Impact**: If the value exceeds the specified length, the driver now throws an exception instead of silently truncating data.
  - **Action required**: Applications that relied on implicit truncation must provide a parameter length that is large enough for the actual value.

### Changed

- **Enhance Always Encrypted VSM/HGS Enclave Attestation Validation** [#2993](https://github.com/microsoft/mssql-jdbc/pull/2993)
  - **What was changed**: Strengthened attestation validation for VSM/HGS enclaves in the Always Encrypted with secure enclaves flow.
  - **Who benefits**: Applications using Always Encrypted with secure enclaves and enclave attestation.
  - **Impact**: Improves the robustness of enclave attestation validation while preserving existing configuration semantics.

- **Harden getReference() to Omit Sensitive Connection Properties from JNDI Reference** [#2992](https://github.com/microsoft/mssql-jdbc/pull/2992)
  - **What was changed**: `getReference()` no longer includes sensitive connection properties in the emitted JNDI `Reference`.
  - **Who benefits**: Applications binding `SQLServerDataSource` instances into JNDI.
  - **Impact**: Reduces the risk of exposing credentials and other sensitive settings through JNDI references.

- **Make Troubleshooting/Debugging custom accessTokenCallbackClass Possible** [#2990](https://github.com/microsoft/mssql-jdbc/pull/2990)
  - **What was changed**: Preserved the original exception (instead of only its cause) when failures occur in custom `accessTokenCallbackClass` handling.
  - **Who benefits**: Applications using a custom `accessTokenCallbackClass` and teams diagnosing callback initialization/execution failures.
  - **Impact**: Improves diagnosability and error visibility for custom token callback failures, without changing authentication flow behavior.

- **Harden ActiveDirectoryInteractive Callback with form_post** [#2956](https://github.com/microsoft/mssql-jdbc/pull/2956)
  - **What was changed**: The ActiveDirectoryInteractive authentication callback now uses `form_post` response mode.
  - **Who benefits**: Applications using Active Directory Interactive authentication.
  - **Impact**: Improves the security of the interactive authentication redirect flow.

- **Improve JAAS Configuration Handling in Kerberos Authentication** [#2961](https://github.com/microsoft/mssql-jdbc/pull/2961)
  - **What was changed**: Improved handling of JAAS configuration during Kerberos authentication.
  - **Who benefits**: Applications using Kerberos authentication with custom JAAS configurations.
  - **Impact**: Provides more predictable JAAS configuration resolution without breaking existing setups.

- **Optimize the ResultSet Read Path and Reduce Allocation Overhead** [#2974](https://github.com/microsoft/mssql-jdbc/pull/2974)
  - **What was changed**: Reduced allocations along the `ResultSet` read path.
  - **Who benefits**: Applications reading large result sets.
  - **Impact**: Lowers memory pressure and improves throughput on the read hot path with no behavioral change.

- **Allocation-Free readBigDecimal() Fast Path for Small DECIMAL/NUMERIC Values** [#2975](https://github.com/microsoft/mssql-jdbc/pull/2975)
  - **What was changed**: Added an allocation-free fast path for reading small `DECIMAL`/`NUMERIC` values.
  - **Who benefits**: Applications reading many small decimal/numeric values.
  - **Impact**: Reduces allocation overhead for common decimal reads while preserving exact values.

- **Guard loggerExternal.entering/exiting with isLoggable(FINER) Across the Driver** [#2955](https://github.com/microsoft/mssql-jdbc/pull/2955)
  - **What was changed**: Guarded `loggerExternal.entering`/`exiting` calls with `isLoggable(FINER)` throughout the driver.
  - **Who benefits**: All applications, especially on performance-sensitive paths.
  - **Impact**: Avoids unnecessary logging work when FINER logging is disabled; no behavior change when logging is enabled.

- **Bump azure-identity to 1.18.4 and azure-security-keyvault-keys to 4.11.1** [#2984](https://github.com/microsoft/mssql-jdbc/pull/2984)
  - **What was changed**: Upgraded the optional `azure-identity` and `azure-security-keyvault-keys` dependencies.
  - **Who benefits**: Applications using Azure AD authentication and Azure Key Vault features.
  - **Impact**: Picks up upstream fixes and improvements from the Azure SDK dependencies.

- **Clarify JDBC 4.3 Partial Support in README Build Instructions** [#2967](https://github.com/microsoft/mssql-jdbc/pull/2967)
  - **What was changed**: Documentation clarifying JDBC 4.3 partial support in the README build instructions.
  - **Who benefits**: Users building the driver and evaluating JDBC specification support.
  - **Impact**: Improves documentation clarity; no runtime impact.

### Fixed

- **Fix Regression: Missing Intermediate Update Counts in Multi-Statement PreparedStatement Execution** [#2941](https://github.com/microsoft/mssql-jdbc/pull/2941)
  - **What was fixed**: Restored intermediate update counts when executing multi-statement prepared statements.
  - **Who benefits**: Applications relying on update counts from multi-statement batches.
  - **Impact**: Corrects a regression in reported update counts without affecting other execution paths.

- **Avoid Extra Whitespace Around Prepared Statement Parameter Markers** [#2958](https://github.com/microsoft/mssql-jdbc/pull/2958)
  - **What was fixed**: Removed extra whitespace injected around prepared statement parameter markers.
  - **Who benefits**: Applications sensitive to generated SQL text and prepared statement plan reuse.
  - **Impact**: Corrects a regression in generated parameter marker formatting.

- **Route Enclave AE CEK Lookup Through SQLServerSymmetricKeyCache** [#2964](https://github.com/microsoft/mssql-jdbc/pull/2964)
  - **What was fixed**: Routed enclave Always Encrypted CEK lookups through `SQLServerSymmetricKeyCache` (#2957) so repeated enclave queries reuse the cached plaintext CEK instead of resolving it from the key store on every execution.
  - **Who benefits**: Applications using Always Encrypted with secure enclaves (AE v2), especially with a remote CMK store such as Azure Key Vault.
  - **Impact**: Significantly reduces per-query latency and key-store round-trips (avoiding AKV throttling / `429 Too Many Requests` under load) by hitting the key store once per CEK within the cache TTL, aligning enclave caching behavior with the non-enclave path.

- **Preserve Original Exception Cause Chain in Socket/IO Error Paths** [#2970](https://github.com/microsoft/mssql-jdbc/pull/2970)
  - **What was fixed**: Preserved the original exception cause chain in socket/IO error paths (#2969).
  - **Who benefits**: Applications diagnosing connection and I/O failures.
  - **Impact**: Improves diagnosability by retaining the underlying cause of socket/IO errors.

- **Prevent Infinite Recursion in SQLServerError Bean Serialization** [#2971](https://github.com/microsoft/mssql-jdbc/pull/2971)
  - **What was fixed**: Prevented infinite recursion during `SQLServerError` bean serialization (#2968).
  - **Who benefits**: Applications and frameworks that serialize `SQLServerError` as a bean.
  - **Impact**: Eliminates a StackOverflowError during serialization.

- **Fix Login TLS Handshake Hangs on Android (Conscrypt)** [#2980](https://github.com/microsoft/mssql-jdbc/pull/2980)
  - **What was fixed**: Read up to `maxBytes` during the SSL handshake to prevent login TLS handshake hangs on Android (Conscrypt).
  - **Who benefits**: Applications connecting from Android environments using the Conscrypt security provider.
  - **Impact**: Resolves connection hangs during the TLS handshake on affected platforms.

- **Fix Trigger Name Collision in StatementTest** [#2950](https://github.com/microsoft/mssql-jdbc/pull/2950)
  - **What was fixed**: Resolved a trigger name collision in `StatementTest`.
  - **Who benefits**: Contributors and CI pipelines.
  - **Impact**: Improves test reliability without affecting runtime behavior.

- **Fix CI-MACOS Flakiness in Connection-Timeout Tests** [#2953](https://github.com/microsoft/mssql-jdbc/pull/2953)
  - **What was fixed**: Gave the login phase adequate headroom to reduce flakiness in connection-timeout tests on macOS CI.
  - **Who benefits**: Contributors and CI pipelines.
  - **Impact**: Improves test stability without affecting runtime behavior.

- **Fix Flaky Tests: RequestBoundaryMethodsTest.testThreads Hang and MessageHandlerTest Timing Bounds** [#2981](https://github.com/microsoft/mssql-jdbc/pull/2981)
  - **What was fixed**: Addressed a hang in `RequestBoundaryMethodsTest.testThreads` and tightened timing bounds in `MessageHandlerTest`.
  - **Who benefits**: Contributors and CI pipelines.
  - **Impact**: Improves test stability without affecting runtime behavior.

## [13.5.0] Preview Release

### Added

- **Add Enhanced Routing Support for Hyperscale Reader Endpoints** [#2935](https://github.com/microsoft/mssql-jdbc/pull/2935)
**What was added**: Implemented TDS FEATUREEXT 0x0F negotiation and ENVCHANGE 0x21 parsing to support Hyperscale reader endpoints that load balance connections across named replicas, including routed database name propagation in Login7.
**Who benefits**: Applications connecting to Azure SQL Hyperscale databases using reader endpoints for read scale-out.
**Impact**: Enables automatic connection routing to named replicas with correct database context, while maintaining backward compatibility with servers that do not support enhanced routing.

- **Add Support for JDK 26** [#2939](https://github.com/microsoft/mssql-jdbc/pull/2939)
**What was added**: New jre26 build profile for both Maven and Gradle, with updated compiler settings and test dependencies.
**Who benefits**: Applications running on JDK 26.
**Impact**: Enables building and testing the driver on JDK 26 without changing runtime behavior.

- **Add defaultTransactionIsolation Connection Property** [#2918](https://github.com/microsoft/mssql-jdbc/pull/2918)
**What was added**: New `defaultTransactionIsolation` connection property allowing users to specify the initial transaction isolation level via JDBC URL or SQLServerDataSource, with automatic execution of `SET TRANSACTION ISOLATION LEVEL` upon connection establishment.
**Who benefits**: Applications requiring a specific isolation level at connection time, especially in connection pool and third-party tool environments.
**Impact**: Simplifies configuration of isolation levels without requiring application code changes.

- **Add Defense-in-Depth XML Secure Processing to SAXSource and StAXSource Paths** [#2915](https://github.com/microsoft/mssql-jdbc/pull/2915)
**What was added**: Enabled FEATURE_SECURE_PROCESSING and DTD/external entity protections on SAXSource and StAXSource parser paths in SQLServerSQLXML, matching existing DOMSource hardening.
**Who benefits**: All users of the SQLXML API.
**Impact**: Uniformly hardens all three XML parser paths as defense-in-depth, complementing SQL Server's storage-layer DTD rejection.

- **Add XA State Machine Test with Randomized Transaction Testing** [#2923](https://github.com/microsoft/mssql-jdbc/pull/2923)
**What was added**: State-machine based randomized test coverage for XA transaction flows.
**Who benefits**: Driver maintainers and CI stability efforts.
**Impact**: Improves edge-case detection for XA transaction scenarios with reproducible failures.

- **[Retire FX] Port Functional Test Scenarios for TVP** [#2901](https://github.com/microsoft/mssql-jdbc/pull/2901)
**What was added**: Migrated legacy FX functional test scenarios for Table-Valued Parameters into JUnit 5.
**Who benefits**: Contributors and CI validation pipelines.
**Impact**: Advances FX test retirement with full behavioral parity.

- **Port FX ResultSet Tests to State-Machine Based JUnit 5 Tests** [#2912](https://github.com/microsoft/mssql-jdbc/pull/2912)
**What was added**: Migrated FX ResultSet regression tests to state-machine based JUnit 5 tests.
**Who benefits**: Contributors and CI validation pipelines.
**Impact**: Improves test reproducibility and edge-case detection for ResultSet operations.

- **Port FX Statement Execution Scenarios to State-Machine Based Tests** [#2908](https://github.com/microsoft/mssql-jdbc/pull/2908)
**What was added**: Migrated FX statement execution scenarios to state-machine based JUnit 5 tests.
**Who benefits**: Contributors and CI validation pipelines.
**Impact**: Completes state-machine coverage for statement execution paths.

- **Port Functional Test Scenarios for Sparse Columns to JUnit** [#2922](https://github.com/microsoft/mssql-jdbc/pull/2922)
**What was added**: Migrated legacy FX sparse column test scenarios into JUnit 5.
**Who benefits**: Contributors and CI validation pipelines.
**Impact**: Extends FX test retirement coverage to sparse column scenarios.

- **[Retire FX] Port Functional Test Scenarios for Globalization** [#2924](https://github.com/microsoft/mssql-jdbc/pull/2924)
**What was added**: Migrated legacy FX globalization test scenarios into JUnit 5.
**Who benefits**: Contributors and CI validation pipelines.
**Impact**: Extends FX test retirement coverage to globalization scenarios.

### Changed

- **Improve Class Validation in Util.newInstance() by Deferring Initialization** [#2914](https://github.com/microsoft/mssql-jdbc/pull/2914)
**What was changed**: Updated `Util.newInstance()` to use `Class.forName(className, false, classLoader)` to defer class initialization until after `isAssignableFrom()` validation completes, with a classloader fallback strategy.
**Who benefits**: Applications using connection properties such as `trustManagerClass`, `socketFactoryClass`, and `accessTokenCallbackClass`.
**Impact**: Strengthens validation of user-supplied class names by ensuring type checks occur before any static initialization side effects.

### Fixed

- **Fix Integer Overflow When Reading PLP Chunk Sizes from TDS Stream** [#2916](https://github.com/microsoft/mssql-jdbc/pull/2916)
**What was fixed**: Prevented CWE-190 integer overflow in `readBytesInternal()` when casting unsigned 32-bit PLP chunk sizes from long to int.
**Who benefits**: Applications processing large PLP data streams.
**Impact**: Ensures safe handling of chunk sizes exceeding Integer.MAX_VALUE in the TDS stream reader.

- **Fix Socket Hang When socketTimeout Not Set During Federated Auth Login** [#2927](https://github.com/microsoft/mssql-jdbc/pull/2927)
**What was fixed**: Corrected pre-connection socket timeout computation so that `loginTimeout` properly bounds socket I/O when `socketTimeout` defaults to 0 (unlimited).
**Who benefits**: Applications using federated authentication (Managed Identity, Azure AD) without an explicit `socketTimeout`.
**Impact**: Resolves indefinite connection hangs during federated auth login while preserving post-login unlimited socket timeout semantics.

- **Fix User Agent String in Case of an Exception** [#2926](https://github.com/microsoft/mssql-jdbc/pull/2926)
**What was fixed**: User agent string fields are now populated with "Unknown" when an exception occurs during collection, preventing malformed telemetry data.
**Who benefits**: All users of the driver's user agent telemetry feature.
**Impact**: Ensures robust user agent string generation regardless of runtime environment errors.

- **Fix getIndexInfo() Returning ORDINAL_POSITION=0 for INCLUDE Columns** [#2943](https://github.com/microsoft/mssql-jdbc/pull/2943)
**What was fixed**: Narrowed the supplemental columnstore index query to restrict results to columnstore index types only (`i.type IN (5, 6)`) and replaced `ic.key_ordinal` with `ic.index_column_id` for correct 1-based ordinal positions.
**Who benefits**: Applications querying index metadata on tables with INCLUDE columns or columnstore indexes.
**Impact**: Eliminates JDBC specification violations (ORDINAL_POSITION=0) and prevents downstream IndexOutOfBoundsException errors.

- **Fix Flaky Randomized Statement Test** [#2930](https://github.com/microsoft/mssql-jdbc/pull/2930)
**What was fixed**: Aligned getGeneratedKeys() with the FX framework pattern in randomized Statement tests.
**Who benefits**: Contributors and CI pipelines.
**Impact**: Improves test stability without affecting runtime behavior.

- **Fix XA Test Timeout Issue in testXAWithIsolationLevels** [#2933](https://github.com/microsoft/mssql-jdbc/pull/2933)
**What was fixed**: Resolved timeout issue in XA isolation level tests.
**Who benefits**: Contributors and CI pipelines.
**Impact**: Improves test reliability without affecting runtime behavior.

- **Add legacyFxXa Tag in Exclude Group for build.gradle** [#2937](https://github.com/microsoft/mssql-jdbc/pull/2937)
**What was fixed**: Added the legacyFxXa test tag to the Gradle exclude group to prevent test execution conflicts.
**Who benefits**: Contributors running tests via Gradle.
**Impact**: Ensures correct test filtering in the Gradle build.

## [13.4.0] Stable Release

### Added

- **Add Test Coverage for Mixed-Type Vector Columns (FLOAT32 and FLOAT16)** [2907](https://github.com/microsoft/mssql-jdbc/pull/2907)
**What was added**: Expanded the vector test suite to validate scenarios where VECTOR(FLOAT32) and VECTOR(FLOAT16) columns coexist in the same schema, including coverage for JDBC operations and bulk copy workflows.
**Who benefits**: Developers building vector-based workloads that mix float32 and float16 vector columns within the same database schema.
**Impact**: Ensures reliable driver behavior and compatibility for mixed vector types across CRUD operations, bulk copy, metadata, and advanced database objects such as stored procedures and TVPs.

## [13.3.2] Preview Release

### Added

- **Add VECTOR(FLOAT16) Subtype Support** [#2899](https://github.com/microsoft/mssql-jdbc/pull/2899)
**What was added**: Introduced support for the VECTOR(FLOAT16) subtype, including feature negotiation and IEEE-754 compliant serialization/deserialization between Java Float[] and half-precision wire format.
**Who benefits**: Applications building AI, embeddings, and vector search workloads that require reduced memory footprint and network payload.
**Impact**: Enables efficient float16 vector storage and transmission while preserving backward compatibility and the existing Java programming model.

- **Add prepareMethod=none Execution Path**[#2890](https://github.com/microsoft/mssql-jdbc/pull/2890)
**What was added**: New prepareMethod=none option that forces literal parameter substitution with SQL batch execution, bypassing server-side prepared statement handles (sp_prepexec / sp_prepare).
**Who benefits**: Applications preferring SQL Server–managed plan caching without driver-managed prepared handle reuse.
**Impact**: Executes prepared statements as plain SQL batches, maintaining connection-level temp tables and providing a simplified alternative execution model while leaving the default behavior unchanged.

- **Statement-Level Performance Logger Metrics**[#2885](https://github.com/microsoft/mssql-jdbc/pull/2885)
**What was added**: Extended Performance Logger to capture detailed execution metrics for Statement and PreparedStatement (REQUEST_BUILD, FIRST_SERVER_RESPONSE, PREPARE, PREPEXEC, EXECUTE).
**Who benefits**: Developers and performance engineers analyzing execution timing and driver behavior.
**Impact**: Provides granular observability across all statement execution paths with minimal overhead.

- **StateMachineTest Framework for JUnit 5**[#2887](https://github.com/microsoft/mssql-jdbc/pull/2887)
**What was added**: Lightweight, seed-reproducible state-machine testing framework for randomized JDBC state exploration.
**Who benefits**: Driver maintainers and CI stability efforts.
**Impact**: Improves edge-case detection with reproducible failures without third-party dependencies.

- **Add AI-Assisted Development Context Files**[#2882](https://github.com/microsoft/mssql-jdbc/pull/2882)
**What was added**: ARCHITECTURE.md, GLOSSARY.md, and PATTERNS.md to guide AI-assisted development.
**Who benefits**: Contributors using AI coding assistants.
**Impact**: Improves code consistency and productivity by documenting architecture and established design patterns.

- **Enhance Code Coverage (CallableStatement, DatabaseMetaData, PreparedStatement)**[#2875](https://github.com/microsoft/mssql-jdbc/pull/2875)
**What was added**: Expanded unit and integration test coverage for key driver components including SQLServerCallableStatement, SQLServerDatabaseMetaData, and SQLServerPreparedStatement.
**Who benefits**: Driver maintainers and users relying on stable metadata, statement execution, and callable behavior.
**Impact**: Improves regression detection and long-term stability.

- **New Bug Regression Tests in JUnit**[#2888](https://github.com/microsoft/mssql-jdbc/pull/2888)
**What was added**: Migrated legacy FX regression tests (37 scenarios) covering statement execution, ResultSet behavior, batching, cursors, and transaction flows into JUnit with full behavioral parity.
**Who benefits**: Contributors and CI validation pipelines.
**Impact**: Achieves complete FX regression coverage with reproducible execution paths and improved long-term reliability.

###Changed

- **Remove ADAL Dependency – Migrate Windows AAD Integrated Auth to MSQA APIs**[#2864](https://github.com/microsoft/mssql-jdbc/pull/2864)
**What was changed**: Replaced deprecated ADAL-based adalsql.dll flow with MSQA (mssql-auth.dll, MSAL C++).
**Who benefits**: Users of Windows Active Directory Integrated Authentication.
**Impact**: Fully removes legacy ADAL dependency, aligns with Microsoft deprecation guidance, and modernizes authentication architecture.

- **Refactor DatabaseMetaData.getColumns() to use sp_columns_170 with fallback**[#2883](https://github.com/microsoft/mssql-jdbc/pull/2883)
**What was changed**: getColumns() now prefers sp_columns_170 (SQL Server 2025) for accurate metadata on newer types such as VECTOR and enhanced JSON, with automatic fallback to sp_columns_100.
**Who benefits**: Applications performing schema discovery against SQL Server 2025 and Azure environments.
**Impact**: Ensures correct metadata for new engine features while preserving backward compatibility with older SQL Server versions.

- **Version Bumps to Address CVEs in Transitive Dependencies**[#2894](https://github.com/microsoft/mssql-jdbc/pull/2894)
**What was changed**: Upgraded azure-identity to 1.18.2 and msal4j to 1.23.1, which in turn update transitive dependencies including Netty (4.1.130.Final), Reactor Netty (1.2.13), and Nimbus JOSE JWT (10.0.1).
**Who benefits**: Applications using Azure Active Directory authentication and Azure Identity–based connection flows.
**Impact**: Resolves security vulnerabilities in transitive dependencies, including CVE-2025-67735, CVE-2025-53864, CVE-2025-58056, CVE-2025-58057, CVE-2025-55163, CVE-2025-24970, CVE-2025-22227, and CVE-2025-25193, with no breaking API changes.

###Fixed

- **Fix Cross-Database Stored Procedure Execution with Named Parameters**[#2895](https://github.com/microsoft/mssql-jdbc/pull/2895)
**What was fixed**: Ensured sp_sproc_columns is fully qualified with database.sys to avoid context errors.
**Who benefits**: Applications calling procedures across databases with named parameters.
**Impact**: Resolves metadata lookup failures and eliminates schema name-squatting security risks.

- **Exception Chaining for Nested Stored Procedure Errors**[#2886](https://github.com/microsoft/mssql-jdbc/pull/2886)
**What was fixed**: Multiple nested RAISERROR calls now surface correctly via SQLException.getNextException.
**Who benefits**: Applications invoking nested stored procedures.
**Impact**: Aligns driver behavior with SQL Server semantics while preserving backward compatibility through lazy exception chaining.

- **Remove Outdated Regex Delimiter Comment (Bulk CSV)**[#2880](https://github.com/microsoft/mssql-jdbc/pull/2880)
**What was fixed**: Updated comment to clarify delimiters are treated as literal text in SQLServerBulkCSVFileRecord.
**Who benefits**: Users of bulk CSV ingestion.
**Impact**: Aligns documentation with actual driver behavior.

## [13.3.1] Preview Release

### Added

- **Introduce prepareMethod=scopeTempTablesToConnection for PreparedStatements with temp tables** [#2844](https://github.com/microsoft/mssql-jdbc/pull/2844)
**What was added**: New prepareMethod option that scopes temporary tables created in prepared statements to the connection by using literal parameter substitution instead of server-side prepared handles.
**Who benefits**: Developers using temporary tables (#temp) inside PreparedStatement executions.
**Impact**: Ensures temporary tables remain visible across executions of different prepared statements/statements within the same connection.

- **Send User Agent Information via TDS Feature Extension** [#2848](https://github.com/microsoft/mssql-jdbc/pull/2848)
**What was added**: User agent telemetry is sent to SQL Server using a new LOGIN7 TDS Feature Extension (USERAGENT).
**Who benefits**: Platform owners and maintainers analyzing driver usage patterns and runtime environments.
**Impact**: Improves telemetry accuracy and enables data-driven testing and support decisions without affecting application behavior.

- **Enable Vector and JSON Tests on SQL Server 2025** [#2846](https://github.com/microsoft/mssql-jdbc/pull/2846)
**What was added**: Test coverage for vector and JSON features on SQL Server 2025 with a new xSQLv17 test tag.
**Who benefits**: Contributors validating driver compatibility with the latest SQL Server release.
**Impact**: More testing coverage increases confidence in SQL Server 2025 vector and JSON functionality.

- **Enhance Code Coverage for SQLServerResultSet** [#2870](https://github.com/microsoft/mssql-jdbc/pull/2870)
**What was added**: Expanded unit test coverage for SQLServerResultSet.
**Who benefits**: Driver maintainers and contributors.
**Impact**: Improves long-term stability and regression detection.

### Changed

- **Update bundle-version in Manifest to Include JRE Suffix** [#2876](https://github.com/microsoft/mssql-jdbc/pull/2876)
**What changed**: Bundle-Version in the manifest now includes the jre8 / jre11 suffix to match the JAR file name.
**Who benefits**: Users and tooling relying on OSGi metadata consistency.
**Impact**: Aligns manifest metadata with published artifacts and avoids ambiguity.

### Fixed

- **SQL Server Integrity Enhancement Support in supportsIntegrityEnhancementFacility** [#2745](https://github.com/microsoft/mssql-jdbc/pull/2745)
**What was fixed**: Corrected metadata reporting to reflect SQL Server’s support for integrity constraints.
**Who benefits**: Applications relying on JDBC metadata to determine database capabilities.
**Impact**: Ensures accurate reporting of primary key, foreign key, check, unique, and NOT NULL constraint support.

- **Fix Geography Coordinate Parsing with Scientific Notation** [#2837](https://github.com/microsoft/mssql-jdbc/pull/2837)
**What was fixed**: Prevented NumberFormatException when parsing Geography coordinates expressed in scientific notation.
**Who benefits**: Applications working with very small spatial coordinate values.
**Impact**: Enables correct handling of negative exponents in WKT parsing.

- **Bulk Copy Batch Insert: Proper Fallback for SQL Functions** [#2845](https://github.com/microsoft/mssql-jdbc/pull/2845)
**What was fixed**: Automatic fallback to standard batch execution when SQL functions are used in bulk copy batch inserts.
**Who benefits**: Users executing PreparedStatement.executeBatch() with expressions like len(?) or encryption functions.
**Impact**: Prevents bulk copy failures while preserving performance for compatible statements.

- **Fix Bulk Copy Batch Insert with Persisted Computed Columns** [#2855](https://github.com/microsoft/mssql-jdbc/pull/2855)
**What was fixed**: Corrected destination column validation logic to ignore computed persisted columns in bulk copy batch insert.
**Who benefits**: Users performing bulk inserts into tables with computed columns.
**Impact**: Prevents false “invalid column mapping” errors and restores bulk copy compatibility.

- **Fix DatabaseMetaData.getIndexInfo() Collation Conflict in UNION ALL** [#2867](https://github.com/microsoft/mssql-jdbc/pull/2867)
**What was fixed**: Resolved collation conflicts when server and database collations differ in the query executed by getIndexInfo call.
**Who benefits**: Applications querying index metadata in mixed-collation environments.
**Impact**: Ensures reliable metadata retrieval by applying COLLATE DATABASE_DEFAULT consistently.

- **Fix getSchemas() Returning NULL TABLE_CATALOG for Built-in Schemas** [#2872](https://github.com/microsoft/mssql-jdbc/pull/2872)
**What was fixed**: Corrected catalog resolution logic for built-in schemas like dbo, sys etc.
**Who benefits**: Applications consuming schema metadata.
**Impact**: Ensures JDBC-compliant catalog reporting for all schemas.

- **Fix Statement.execute() Skipping Update Count After Batch Error** [#2866](https://github.com/microsoft/mssql-jdbc/pull/2866)
**What was fixed**: Prevented loss of valid update counts following an error in mixed batch execution.
**Who benefits**: Applications using Statement.execute() with mixed DML and query batches.
**Impact**: Restores correct JDBC result traversal semantics after exceptions.

- **Support IP Address Validation in Certificate SAN** [#2873](https://github.com/microsoft/mssql-jdbc/pull/2873)
**What was fixed**: Added RFC 5280–compliant IP address validation in SSL certificate SAN checks.
**Who benefits**: Users connecting via IP address over TLS.
**Impact**: Removes need for hostname workarounds while preserving strict security guarantees.

- **Fix TVP Type Name Collision in CallableStatement Tests** [#2869](https://github.com/microsoft/mssql-jdbc/pull/2869)
**What was fixed**: Eliminated test failures caused by table-valued parameter type name collisions.
**Who benefits**: Contributors and CI pipelines.
**Impact**: Improves test reliability without affecting runtime behavior.

## [13.3.0] Preview Release

### Added

- **Performance logger and callback handling mechanism** [#2706](https://github.com/microsoft/mssql-jdbc/pull/2706)
  **What was added**: Introduced performance logging framework to track critical driver operations such as connection time, prelogin, login, and token acquisition.
  **Who benefits**: Developers and operators monitoring JDBC driver performance.
  **Impact**: Enables visibility into driver-level latencies via com.microsoft.sqlserver.jdbc.PerformanceMetrics.Connection logger and extensible callback infrastructure for future metrics.

- **Test enhancements** [#2712](https://github.com/microsoft/mssql-jdbc/pull/2712)
  **What changed**: Improved unit test coverage for SQLServerConnectionTest, SQLServerDatabaseMetaData and few more classes.
  **Who benefits**: Contributors and maintainers.
  **Impact**: Improves code coverage with junit tests.
  
### Changed

- **Java 25 (LTS) support and removal of non-LTS versions 22–24** [#2821](https://github.com/microsoft/mssql-jdbc/pull/2821)
  **What changed**: Added official support for Java 25 (LTS) and removed non-LTS Java versions (22–24) from Maven and Gradle build configurations.
  **Who benefits**: Developers aligning builds with long-term supported Java versions.
  **Impact**: Ensures continued compatibility and stability with LTS Java releases; simplifies build maintenance.
  
### Fixed

- **Bulk insert parsing of isolated quotes in tab-delimited data** [#2795](https://github.com/microsoft/mssql-jdbc/pull/2795)
  **What was fixed**: Resolved IndexOutOfBoundsException caused by incorrect quote state handling during tab-delimited bulk copy operations.
  **Who benefits**: Users performing bulk inserts from tab-delimited data containing isolated quotes.
  **Impact**: Ensures isolated quotes are treated as literal characters; improves parsing reliability and consistency.

- **PreparedStatement INSERT update Count with triggers and multi-Value inserts** [#2817](https://github.com/microsoft/mssql-jdbc/pull/2817)
  **What was fixed**: Corrected inaccurate update counts returned by PreparedStatement for multi-value INSERT statements with triggers.
  **Who benefits**: Developers relying on accurate update counts in batch or trigger-based inserts.
  **Impact**: Ensures consistent and accurate update count behavior across all INSERT execution scenarios.

- **Fix for fatal error handling in DONE tokens** [#2741](https://github.com/microsoft/mssql-jdbc/pull/2741)
  **What was fixed**: Corrected TDS message handling to properly detect and propagate fatal severity (25+) errors.
  **Who benefits**: Applications needing reliable error propagation during critical SQL Server failures.
  **Impact**: Prevents silent failures and ensures robust TDS stream recovery during fatal error conditions.

- **Fix for getParameterMetaData() crash with table-valued parameters** [#2746](https://github.com/microsoft/mssql-jdbc/pull/2746)
  **What was fixed**: Prevented SQLServerException when calling getParameterMetaData() on statements using Table-Valued Parameters (TVPs).
  **Who benefits**: Developers using structured or table-valued parameters.
  **Impact**: Restores correct metadata extraction for TVP parameters, ensuring full JDBC metadata compatibility.

- **supportsIntegrityEnhancementFacility() returns accurate value** [#2828](https://github.com/microsoft/mssql-jdbc/pull/2828)
  **What was fixed**: Corrected DatabaseMetaData.supportsIntegrityEnhancementFacility() to return true for SQL Server.
  **Who benefits**: Applications querying database metadata for integrity constraint support.
  **Impact**: Accurately reports SQL Server’s full support for primary, foreign key, and check constraints.

- **Fix bulk copy for batch insert to support InputStream data** (#2826)(https://github.com/microsoft/mssql-jdbc/pull/2826)
  **What was fixed**: Enabled setBinaryStream() to work correctly with Bulk Copy for Batch Insert into VARBINARY(MAX) columns.
  **Who benefits**: Developers inserting large binary data via streams.
  **Impact**: Prevents “invalid hex format” errors; ensures InputStream-based binary inserts work seamlessly.

- **Addressed failure on Azure Synapse serverless SQL pool caused by the unsupported sp_statistics procedure** [#2839](https://github.com/microsoft/mssql-jdbc/pull/2839)
  **What changed**: Added a try–catch fallback in getIndexInfoAzureDW() to query sys.indexes, sys.index_columns, sys.columns, and sys.tables when sp_statistics is unavailable.
  **Who benefits**: Applications retrieving index metadata from Azure Synapse serverless SQL pool or other environments lacking sp_statistics.
  **Impact**: Ensures reliable metadata retrieval through a sys.indexes fallback, consistent NON_UNIQUE mapping, and aligned behavior with Azure SQL Database.

- **Test cleanup** [#2734](https://github.com/microsoft/mssql-jdbc/pull/2734)
  **What changed**: Updated tests to clean up temporary objects post-execution.
  **Who benefits**: Contributors and maintainers.
  **Impact**: Reduces test flakiness and improves maintainability of the test suite.


## [13.2.0] Stable Release

### Changed

- **Use sys.all_objects for accurate function and procedure filtering** [#2705](https://github.com/microsoft/mssql-jdbc/pull/2705)
  **What changed**: Differentiated stored procedures and functions using sys.all_objects instead of sp_stored_procedures.
  **Who benefits**: Developers using getProcedures() and getFunctions() in JDBC.
  **Impact**: Ensures correct metadata retrieval, preventing confusion from mixed results.

### Fixed issues

- **Fix trustStoreType JVM property consultation in SSL Connections** [#2724](https://github.com/microsoft/mssql-jdbc/pull/2724)
  **What was fixed**: Ensured fallback to JVM system property javax.net.ssl.trustStoreType if connection property is unset.
  **Who benefits**: Users configuring SSL via system properties.
  **Impact**: Enables proper SSL trust store resolution, improving compatibility with system configurations.

- **Remove Static JAAS Configuration Setting in KerbAuthentication** [#2590](https://github.com/microsoft/mssql-jdbc/pull/2590)
  **What was fixed**: Removed the driver's JVM-wide JAAS configuration override during Kerberos authentication initialization.
  **Who benefits**: Applications using Kerberos authentication, especially those sharing a JVM with other JAAS-based libraries or application servers.
  **Impact**: Preserves application-managed JAAS settings, avoids interference with other authentication components, and reduces unnecessary configuration-processing and memory overhead.
  **Breaking change in 13.2.0 GA**: Applications using `integratedSecurity=true;authenticationScheme=JavaKerberos` that relied on the driver's implicit `SQLJDBCDriver` JAAS configuration must now configure JAAS explicitly or opt in to the driver's built-in configuration. With the default `useDefaultJaasConfig=false` and no matching JAAS entry, login can fail with an error such as `Kerberos Login failed: Integrated authentication failed ... LoginException (No LoginModules configured for SQLJDBCDriver) ... ClientConnectionId: ...`.
  **Mitigation**: Set `useDefaultJaasConfig=true` in the connection string to use the driver's built-in Kerberos ticket-cache configuration. Alternatively, keep `useDefaultJaasConfig=false`, provide a local JAAS configuration file via the JVM option `-Djava.security.auth.login.config=<path-to-jaas.conf>`, and define a `SQLJDBCDriver` entry (or an entry matching the `jaasConfigurationName` connection property). See [Using Kerberos integrated authentication to connect to SQL Server](https://learn.microsoft.com/sql/connect/jdbc/using-kerberos-integrated-authentication-to-connect-to-sql-server).

- **Addressed a data integrity and performance issue for bulk copy batch inserts with non-Unicode Strings** [#2735](https://github.com/microsoft/mssql-jdbc/pull/2735)
  **What was fixed**: Resolved performance degradation and incorrect string handling in bulk copy batch inserts when useBulkCopyForBatchInsert=true and sendStringParametersAsUnicode=false.
  **Who benefits**: Applications using SQL Server JDBC Bulk Copy for high-volume inserts, especially with non-Unicode or accented character data.
  **Impact**: Restores expected string storage, improves bulk insert performance for bulk copy API.

- **Handle SQL comments at start of query in getGenerateKeys() method** [#2731](https://github.com/microsoft/mssql-jdbc/pull/2731)
  **What was fixed**: Corrected detection of INSERT statements when preceded by SQL comments.
  **Who benefits**: Developers using getGeneratedKeys() after commented SQL inserts.
  **Impact**: Fixes previously failing key retrieval when comments are present before the query.

- **Fix update count handling for multi-statement queries executed via PreparedStatement execute method.** [#2737](https://github.com/microsoft/mssql-jdbc/pull/2737)
  **What was fixed**: Corrected update count handling for multi-statement queries run using PreparedStatement execute method, ensuring accurate counts for INSERT and other DML operations.
  **Who benefits**: Java applications using SQL Server JDBC with multi-statement PreparedStatement executions.
  **Impact**: Eliminates inconsistent update counts between Statement and PreparedStatement, improving reliability of result processing logic.

- **CodeQL suppression fixes** [#2728](https://github.com/microsoft/mssql-jdbc/pull/2728)
  **What was fixed**: Suppressed CodeQL rule [SM05141] with justification for broader usage scenarios.
  **Who benefits**: Developers maintaining code quality tools like CodeQL.
  **Impact**: Prevents unnecessary alerts for valid usage in multi-environment libraries.


## [13.1.1] Preview Release

### Added

- **JSON datatype support** [#2558](https://github.com/microsoft/mssql-jdbc/pull/2558)
  **What was added**: Support for reading and writing JSON columns in SQL Server.
  **Who benefits**: Developers working with semi-structured data in SQL Server.
  **Impact**: Enhances application flexibility by natively handling JSON content, reducing need for manual parsing.

- **Add order hints for Bulk Copy operations** [#2701](https://github.com/microsoft/mssql-jdbc/pull/2701)
  **What was added**: Support for specifying order hints during Bulk Copy.
  **Who benefits**: Data engineers and DBAs managing large data migrations or ETL jobs.
  **Impact**: Improves bulk data load performance.

- **Coding best practices and review process** [#2666](https://github.com/microsoft/mssql-jdbc/pull/2666)
  **What was added**: Introduced contributor guidelines, coding best practices, and review processes.
  **Who benefits**: Open-source contributors and maintainers of the mssql-jdbc project.
  **Impact**: Improves code quality, consistency, and onboarding experience for new contributors.

- **Add new trusted AKV URLs for FR and DE** [#2708](https://github.com/microsoft/mssql-jdbc/pull/2708)
  **What was added**: Registered four new Azure Key Vault and Managed HSM endpoints for France and Germany.
  **Who benefits**: Customers in regulated regions (France, Germany) using AKV for encryption.
  **Impact**: Enables secure key operations via region-specific trusted endpoints.

### Fixed issues

- **Fix for null handling in temporal types with bulk copy** [#2702](https://github.com/microsoft/mssql-jdbc/pull/2702)
  **What was fixed**: Properly handle null values for temporal types when sendTemporalDataTypesAsStringForBulkCopy=false.
  **Who benefits**: Developers using batch insert with native temporal types in bulk copy.
  **Impact**: Prevents failures during bulk inserts, improving reliability of time-sensitive data ingestion.

- **Fix string insertion with bulk copy API when sendStringParametersAsUnicode=false** [#2704](https://github.com/microsoft/mssql-jdbc/pull/2704)
  **What was fixed**: Resolved issue where strings were inserted as byte arrays in batch bulk copy mode when sendStringParametersAsUnicode is set to false.
  **Who benefits**: Developers using non-Unicode string inserts in performance-sensitive batch operations.
  **Impact**:  Ensures string integrity during batch inserts, eliminating silent data corruption.


## [13.1.0] Preview Release

### Added

- **Vector datatype support** [#2634](https://github.com/microsoft/mssql-jdbc/pull/2634)  
  **What was added**: Native support for SQL Server’s new `VECTOR` data type with APIs for inserts, selects, stored procedures, and bulk copy.  
  **Who benefits**: Developers building AI/ML workloads or semantic search applications using vector data in SQL Server.  
  **Impact**: Enables native vector storage and access via JDBC, eliminating the performance overhead of managing vector data as strings.  


- **New connection options, `quotedIdentifier` and `concatNullYieldsNull`** [#2618](https://github.com/microsoft/mssql-jdbc/pull/2618)  
  **What was added**: ) New connection options, `quotedIdentifier` and `concatNullYieldsNull`, to control QUOTED_IDENTIFIER and CONCAT_NULL_YIELDS_NULL session settings for both new and pooled connections.  
  **Who benefits**: Developers needing Sybase-default behavior for their applications.  
  **Impact**: Reduces Sybase migration effort by allowing control of these session values.  


- **Support for temporal and money datatypes when using bulk copy for batch insert operations** [#2670](https://github.com/microsoft/mssql-jdbc/pull/2670)  
  **What was added**: Support for batch inserts of `DATETIME`, `DATE`, `MONEY`, etc., when using the `useBulkCopyForBatchInsert` option.  
  **Who benefits**: High-volume data insert users.  
  **Impact**: Improves performance for previously unsupported types (except in Azure Synapse Analytics (formerly Azure SQL DW).  


- **Mockito integration into JDBC driver tests** [#2644](https://github.com/microsoft/mssql-jdbc/pull/2644)  
  **What was added**: Mockito added as a test dependency.  
  **Who benefits**: Developers and contributors writing unit tests.  
  **Impact**: Enables better control and test coverage.  


### Changed

- **`releaseSavepoint` exception type standardized to `SQLFeatureNotSupported`** [#2583](https://github.com/microsoft/mssql-jdbc/pull/2583)  
  **What changed**: SQLServerException replaced with SQLFeatureNotSupportedException to comply with JDBC specification.  
  **Who benefits**: Developers expecting JDBC standard exceptions.  
  **Impact**: Enables better exception handling in client code.  


- **`ActiveDirectoryPassword` authentication deprecated** [#2624](https://github.com/microsoft/mssql-jdbc/pull/2624)  
  **What changed**: Added deprecation warning for Microsoft Entra ID password authentication method.  
  **Who benefits**: Microsoft Entra ID authentication users.  
  **Impact**: Encourages migration to more secure methods.  


- **Include Columnstore indexes in `getIndexInfo()`** [#2598](https://github.com/microsoft/mssql-jdbc/pull/2598)  
  **What changed**: Replaced `sp_statistics` with a custom query to support all index types.  
  **Who benefits**: Developers using metadata APIs.  
  **Impact**: More accurate index metadata.  


- **Corrected schema filtering in `getSchemas()`** [#2643](https://github.com/microsoft/mssql-jdbc/pull/2643)  
  **What changed**: Ensured schemas are properly filtered when a catalog name is provided.  
  **Who benefits**: Users of metadata functions.  
  **Impact**: Complies with JDBC specification and avoids confusion.  


- **Increased redirection limit** [#2659](https://github.com/microsoft/mssql-jdbc/pull/2659)  
  **What changed**: Raised maximum redirection hops from 1 to 10.  
  **Who benefits**: Azure SQL Fabric users.  
  **Impact**: Enables successful multi-hop connection scenarios.  


### Fixed issues

- **Session recovery with Entra ID authentication and redirect mode** [#2668](https://github.com/microsoft/mssql-jdbc/pull/2668)  
  **What was fixed**: Redirect information is now followed during session recovery when using Entra ID authentication.  
  **Who benefits**: Azure SQL DB users using Entra ID and connection resiliency.  
  **Impact**: Prevents connection recovery failures.  


- **Javadoc build warnings** [#2640](https://github.com/microsoft/mssql-jdbc/pull/2640)  
  **What was fixed**: Cleaned up invalid Javadoc syntax.  
  **Who benefits**: Developers building the driver.  
  **Impact**: Cleaner builds, better docs.  


- **OffsetDateTime formatting in SQLServerDataTable** [#2652](https://github.com/microsoft/mssql-jdbc/pull/2652)  
  **What was fixed**: The `OffsetDateTime` `toString()` method was omitting seconds when seconds are zero, which resulted in the server rejecting those records. Used `DateTimeFormatter` to avoid this invalid format.  
  **Who benefits**: Users inserting `OffsetDateTime` values.  
  **Impact**: Prevents conversion errors.  


- **String comparison in SQLServerDataTable.equals()** [#2653](https://github.com/microsoft/mssql-jdbc/pull/2653)  
  **What was fixed**: Replaced `==` with `.equals()` for strings.  
  **Who benefits**: Anyone comparing data tables.  
  **Impact**: Accurate comparison behavior.  


- **PreparedStatement metadata caching for encrypted columns** [#2663](https://github.com/microsoft/mssql-jdbc/pull/2663)  
  **What was fixed**: Fixed loss of type metadata across `PreparedStatement` reuse.  
  **Who benefits**: Users of Always Encrypted with secure enclaves.  
  **Impact**: Prevents insert failures in batch encryption.  


- **Make IBM security module optional** [#2636](https://github.com/microsoft/mssql-jdbc/pull/2636)  
  **What was fixed**: IBM security dependency is now optional.  
  **Who benefits**: Applications not using IBM modules.  
  **Impact**: Avoids classloading issues.  


- **Invalidate enclave session on reconnect** [#2638](https://github.com/microsoft/mssql-jdbc/pull/2638)  
  **What was fixed**: Enclave session cache no longer reused across reconnects.  
  **Who benefits**: Users of Always Encrypted with secure enclaves in failover configurations.  
  **Impact**: Prevents internal enclave errors due to invalid enclave session references after failover.  


- **File path error handling in `ConfigurableRetryLogic`** [#2650](https://github.com/microsoft/mssql-jdbc/pull/2650)  
  **What was fixed**: Robust error handling for missing/unreadable retry config files.  
  **Who benefits**: All users.  
  **Impact**: Prevents driver errors due to application file path issues.  


- **Suppressed CodeQL warnings for crypto usages** [#2677](https://github.com/microsoft/mssql-jdbc/pull/2677)  
  **What was fixed**: Suppressed CodeQL security warnings for cryptographic use cases.  
  **Who benefits**: Reviewers using CodeQL.  
  **Impact**: Maintains compatibility and audit clarity.  


- **Batch insert fix for case-sensitive column name mismatch** [#2695](https://github.com/microsoft/mssql-jdbc/pull/2695)  
  **What was fixed**: `executeBatch()` now respects case sensitivity of collations when matching column names.  
  **Who benefits**: Applications using case-sensitive/case-insensitive schemas.  
  **Impact**: Avoids metadata retrieval failures during batch inserts.  


## [12.10.0] Stable Release
### Added
- Added provision to set SQLServerBulkCopy options in PreparedStatement [#2555](https://github.com/microsoft/mssql-jdbc/pull/2555)
### Changed
- Changed the scope of BULK_COPY_OPERATION_CACHE to connection [#2594](https://github.com/microsoft/mssql-jdbc/pull/2594)
- Added "requireSecret" exclude tag for tests which require adding a secret to app registration [#2596](https://github.com/microsoft/mssql-jdbc/pull/2596)
- Added com.ibm.security.auth.module and com.sun.security.auth.module as option import [#2609](https://github.com/microsoft/mssql-jdbc/pull/2609)
- Updated driver dependency versions [#2614](https://github.com/microsoft/mssql-jdbc/pull/2614)
### Fixed issues
- Introduced timeouts for MSAL calls [#2562](https://github.com/microsoft/mssql-jdbc/pull/2562)
- Fixed getGeneratedKeys functionality for execute API [#2554](https://github.com/microsoft/mssql-jdbc/pull/2554)
- Fixed ISQLServerConnection java doc reference [#2560](https://github.com/microsoft/mssql-jdbc/pull/2560)
- Fixed OffsetDateTime conversion for pre-Gregorian dates [#2568](https://github.com/microsoft/mssql-jdbc/pull/2568)
- Fix for driver cutting out the question mark from columns labels (aliases) [#2569](https://github.com/microsoft/mssql-jdbc/pull/2569)
- Fixed issue with SQLServerBulkCopy from CSV with setEscapeColumnDelimerts set to true [#2575](https://github.com/microsoft/mssql-jdbc/pull/2575)
- Fixed issue for finding `mssql-jdbc.properties` location in test environments [#2579](https://github.com/microsoft/mssql-jdbc/pull/2579)
- Fixed issue for IBM Semeru Runtime Certified Edition for z/OS and Kerberos [#2581](https://github.com/microsoft/mssql-jdbc/pull/2581)
- Set appropriate value to requestedEncryptionLevel for encrypt=STRICT [#2597](https://github.com/microsoft/mssql-jdbc/pull/2597)
- Add test for ManagedIdentityWithEncryptStrict [#2599](https://github.com/microsoft/mssql-jdbc/pull/2599)
- Check for null when getting DTV values (JDBC spec compliance - getBinaryStream /getAsciiStream will return null when the value is null) [#2600](https://github.com/microsoft/mssql-jdbc/pull/2600)
- Removed scheme from URI before fetching path for CRL path check [#2622](https://github.com/microsoft/mssql-jdbc/pull/2622)

## [12.9.0] Preview Release
### Added
- Added configurable retry logic feature, supporting both statement, and connection, retry [#2396](https://github.com/microsoft/mssql-jdbc/pull/2396)[#2519](https://github.com/microsoft/mssql-jdbc/pull/2519)
- Added JDK 23 support [#2515](https://github.com/microsoft/mssql-jdbc/pull/2515)

### Changed
- Reverted "Execute Stored Procedures Directly" feature, as well as subsequent changes related to the feature [#2488](https://github.com/microsoft/mssql-jdbc/pull/2488)
- Changed MSAL logging from FINEST to FINER [#2489](https://github.com/microsoft/mssql-jdbc/pull/2489)
- Updated project pom file to pull dependencies from public Azure Artifacts Feed [#2504](https://github.com/microsoft/mssql-jdbc/pull/2504)
- Changed how Kerberos authentication acquires subject to provide compatibility for Kerberos with Java 23 and above [#2539](https://github.com/microsoft/mssql-jdbc/pull/2539)
- Removed user and password check for AccessTokenCallback [#2549](https://github.com/microsoft/mssql-jdbc/pull/2549)

### Fixed issues
- Changed driver behavior to allow prepared statement objects to be reused, preventing a "multiple queries are not allowed" error [#2482](https://github.com/microsoft/mssql-jdbc/pull/2482)
- Adjusted DESTINATION_COL_METADATA_LOCK, in SQLServerBulkCopy, so that is properly released in all cases [#2484](https://github.com/microsoft/mssql-jdbc/pull/2484)
- Fixed connection retry behavior when `connectRetryCount` is set to a value greater than 1 [#2513](https://github.com/microsoft/mssql-jdbc/pull/2513)
- Resolved JavaDoc warnings that would appear during project build [#2521](https://github.com/microsoft/mssql-jdbc/pull/2521)
- Fixed infinite loop when removing open statement [#2547](https://github.com/microsoft/mssql-jdbc/pull/2547)

## [12.8.0] Stable Release
### Fixed issues
- Fixed regression with specifying argument names in callable statement syntax [#2480](https://github.com/microsoft/mssql-jdbc/pull/2480)

## [12.7.1] Preview Release
### Added
- Added JDK 22 support [#2414](https://github.com/microsoft/mssql-jdbc/pull/2414)
- Added credential caching for Managed Identity Credential and Default Azure Credential [#2415](https://github.com/microsoft/mssql-jdbc/pull/2415)
- Added Caching SQLServerBulkCopy object for batch insert [#2435](https://github.com/microsoft/mssql-jdbc/pull/2435)
- Added connection level bulk copy metadata caching [#2464](https://github.com/microsoft/mssql-jdbc/pull/2464)
- Added logging to token caching [#2468](https://github.com/microsoft/mssql-jdbc/pull/2468)

### Changed
- Bump org.bouncycastle:bcprov-jdk18on from 1.77 to 1.78 [#2403](https://github.com/microsoft/mssql-jdbc/pull/2403)
- Enum SQLServerSortOrder is now public [#2405](https://github.com/microsoft/mssql-jdbc/pull/2405)
- Bump com.azure:azure-identity from 1.12.1 to 1.12.2 [#2447](https://github.com/microsoft/mssql-jdbc/pull/2447)
- Bump com.microsoft.azure:msal4j from 1.15.0 to 1.15.1 [#2448](https://github.com/microsoft/mssql-jdbc/pull/2448)

### Fixed issues
- Execute stored procedures directly for RPC calls [#2410](https://github.com/microsoft/mssql-jdbc/pull/2410)
- Fix SqlAuthenticationToken constructor accepting unix epoch [#2425](https://github.com/microsoft/mssql-jdbc/pull/2425)
- TokenCredential class shouldn't be required [#2441](https://github.com/microsoft/mssql-jdbc/pull/2441)
- Fixed timestamp string conversion error for CallableStatements [#2449](https://github.com/microsoft/mssql-jdbc/pull/2449)
- Fixed CallableStatements default value regression [#2452](https://github.com/microsoft/mssql-jdbc/pull/2452)
- Fixed parentheses parsing for stored procedure names and function names [#2467](https://github.com/microsoft/mssql-jdbc/pull/2467)

## [12.7.0] Preview Release
### Added
- Server Message Handler and SQLException Chaining [#2251](https://github.com/microsoft/mssql-jdbc/pull/2251)
- Finish support for RFC4180 for CSV bulk insert operations [#2338](https://github.com/microsoft/mssql-jdbc/pull/2338)
- Allow constructing a microsoft.sql.DateTimeOffset instance from a java.time.OffsetDateTime value [#2340](https://github.com/microsoft/mssql-jdbc/pull/2340)
- Added support for TDSType.GUID [#2370](https://github.com/microsoft/mssql-jdbc/pull/2370)

### Changed
- Remove synchronized from Socket overrides [#2337](https://github.com/microsoft/mssql-jdbc/pull/2337)
- Default to RMFAIL instead of RMERR [#2348](https://github.com/microsoft/mssql-jdbc/pull/2348)

### Fixed issues
- Fix to allow connection retries to be disabled by setting connectRetryCount to 0 [#2293](https://github.com/microsoft/mssql-jdbc/pull/2293)
- Fix to ensure metadata returned follows JDBC data type specs [#2326](https://github.com/microsoft/mssql-jdbc/pull/2326)
- Added token cache map to fix use of unintended auth token for subsequent connections [#2341](https://github.com/microsoft/mssql-jdbc/pull/2341)
- Fix calling procedures with output parameters by their four-part syntax [#2349](https://github.com/microsoft/mssql-jdbc/pull/2349)
- Reset socketTimeout to original value after a successful connection open [#2355](https://github.com/microsoft/mssql-jdbc/pull/2355)
- Clear prepared statement cache when resetting statement pool connection [#2361](https://github.com/microsoft/mssql-jdbc/pull/2361)
- Clear prepared statement handle before reconnect [#2364](https://github.com/microsoft/mssql-jdbc/pull/2364)
- Fixed ClassLoader leak of ActivityCorrelator ThreadLocal [#2366](https://github.com/microsoft/mssql-jdbc/pull/2366)
- Check if TDSCommand counter is null before incrementing [#2368](https://github.com/microsoft/mssql-jdbc/pull/2368)
- Escape schema for getProcedures and getProcedureColumns in SQLServerDatabaseMetaData [#2369](https://github.com/microsoft/mssql-jdbc/pull/2369)
- Fix to properly validate money and small money values for BulkCopy [#2379](https://github.com/microsoft/mssql-jdbc/pull/2379)
 
## [12.6.0] Stable Release
### Changed
- Adjusted PreparedStatement cache, so it's cleared before every execute [#2272](https://github.com/microsoft/mssql-jdbc/pull/2272)
- Updated azure-identity, azure-security-keyvault-keys, bouncycastle, and msal library versions [#2279](https://github.com/microsoft/mssql-jdbc/pull/2279)
- Changed `socketTimeout` to ensure it's always less than or equal to `loginTimeout` [#2280](https://github.com/microsoft/mssql-jdbc/pull/2280)
- Change BulkCopy behavior from serializing and deserializing Timestamp objects, to using the objects directly [#2291](https://github.com/microsoft/mssql-jdbc/pull/2291)

### Fixed issues
- Fixed the way ActivityID was defined and used to be more in line with the behavior of other Microsoft drivers [#2254](https://github.com/microsoft/mssql-jdbc/pull/2254)
- Fixed missing getters and setters for `useBulkCopyForBatchInsert` [#2277](https://github.com/microsoft/mssql-jdbc/pull/2277)
- Fixed an issue where, when using the TOP qualifier in a query, the driver returns an error concerning ParameterMetadata [#2287](https://github.com/microsoft/mssql-jdbc/pull/2287)
- Fixed an issue where insert statements with missing whitespace worked correctly in regular cases, but not when using batch inserts [#2290](https://github.com/microsoft/mssql-jdbc/pull/2290)
- Fixed timezone not being properly applied to Timestamps when inserted using batch insert with bulkcopy [#2291](https://github.com/microsoft/mssql-jdbc/pull/2291)
- Fixed locks in IOBuffer to prevent deadlock issues that could arise [#2295](https://github.com/microsoft/mssql-jdbc/pull/2295)
- Fixed an issue where, when an exception has no cause, the exception itself is passed along instead, preventing it from being lost [#2300](https://github.com/microsoft/mssql-jdbc/pull/2300)

## [12.5.0] Preview Release
### Added
- Added connection property, `useDefaultJaasConfig`, to allow Kerberos authentication without any additional external configuration [#2147](https://github.com/microsoft/mssql-jdbc/pull/2147)
- Allow calling of stored procedures directly through use of new connection property `useFlexibleCallableStatements`, simplifying the procedure and improving performance [#2154](https://github.com/microsoft/mssql-jdbc/pull/2154)
- Added connection property, `useDefaultGSSCredential`, to allow the driver to create GSSCredential on behalf of a user using Native GSS-API for Kerberos authentication [#2177](https://github.com/microsoft/mssql-jdbc/pull/2177)
- Added Java 21 support [#2229](https://github.com/microsoft/mssql-jdbc/pull/2229)
- Added connection property, `calcBigDecimalScale`, to allow the driver to calculate scale and precision from Big Decimal inputs [#2248](https://github.com/microsoft/mssql-jdbc/pull/2248)
- Added a new named logger for connection open retries and idle connection resiliency reconnects [#2250](https://github.com/microsoft/mssql-jdbc/pull/2250)

### Changed
- Changed how IBM JDK is checked for to prevent issues with OSGi environments [#2150](https://github.com/microsoft/mssql-jdbc/pull/2150)[#2209](https://github.com/microsoft/mssql-jdbc/pull/2209)
- Updated azure-security-keyvault-keys, bouncycastle, and h2 library versions. As well, Upgraded from `bcprov-jdk15on` and `bcpkix-jdk15on` to `bcprov-jdk18on` and `bcpkix-jdk18on` as the former is no longer being updated [#2162](https://github.com/microsoft/mssql-jdbc/pull/2162)[#2182](https://github.com/microsoft/mssql-jdbc/pull/2182)[#2249](https://github.com/microsoft/mssql-jdbc/pull/2249)
- Changes to bulkcopy to allow for performance improvements when loading a large number of timestamps [#2194](https://github.com/microsoft/mssql-jdbc/pull/2194)
- Added additional errors that should translate to RMFAIL [#2201](https://github.com/microsoft/mssql-jdbc/pull/2201)
- Properly synchronize all calls to MSAL, preventing the driver from making extra calls and providing unnecessary dialogues [#2218](https://github.com/microsoft/mssql-jdbc/pull/2218)
- Changed driver retry behavior to retry the correct number of times based on connectRetryCount. These changes were later reverted prior to the 12.6.0 release [#2247](https://github.com/microsoft/mssql-jdbc/pull/2247)[#2267](https://github.com/microsoft/mssql-jdbc/pull/2267)

### Fixed issues
- Fix to ignore irrelevant computed columns during bulk insert [#1562](https://github.com/microsoft/mssql-jdbc/pull/1562)
- Fixed an issue where signature was not properly verified when using Java Key Store, as well as adding a new API to sign column master key metadata (and return generated signature) for use with Java Key Store and Azure Key Vault [#2160](https://github.com/microsoft/mssql-jdbc/pull/2160)
- Fixed an issue where a null SQLState was returned when trying to convert a date to a long [#2185](https://github.com/microsoft/mssql-jdbc/pull/2185)
- Fixed an issue where schemaPattern was not properly being escaped in SQLServerDatabaseMetadata [#2195](https://github.com/microsoft/mssql-jdbc/pull/2195)
- Fixes getObject()'s erroneous conversion of DateTimeOffset to LocalDateTime [#2204](https://github.com/microsoft/mssql-jdbc/pull/2204)
- Fixed an issue with ParameterMetadata not properly checking for an invalid index 0 [#2217](https://github.com/microsoft/mssql-jdbc/pull/2217)
- Fixed bulkcopy metadata query to make use of cached data, if it's available [#2231](https://github.com/microsoft/mssql-jdbc/pull/2231)
- Fixed an issue when writing TVP row values, where input values were not properly filtered for BigDecimal scale [#2239](https://github.com/microsoft/mssql-jdbc/pull/2239)

## [12.4.0] Stable Release
### Fixed issues
- Revert #2051 (Big decimal precision) / #2116 (Fix for bigDecimal values between 0 and 1 having too high of a precision) [#2176](https://github.com/microsoft/mssql-jdbc/pull/2176)
- Fixed server certificate validation for encrypt=strict [#2174](https://github.com/microsoft/mssql-jdbc/pull/2174)
- Fixed issues identified by SonarQube [#2145](https://github.com/microsoft/mssql-jdbc/pull/2145)

## [12.3.1] Preview Release
### Added
- Added a case to throw XAER_RMFAIL on connection reset for XA transactions [2118](https://github.com/microsoft/mssql-jdbc/pull/2118)
- Added support for Azure Active Directory Service Principal Certificate Authentication [2128](https://github.com/microsoft/mssql-jdbc/pull/2128)
### Changed
- Improved performance of building parameter type definitions [1938](https://github.com/microsoft/mssql-jdbc/pull/1938)
- Removed check condition that had no effect [2129](https://github.com/microsoft/mssql-jdbc/pull/2129)
- Updated azure-security-keyvault-keys, azure-identity, gson and h2 library versions [2133](https://github.com/microsoft/mssql-jdbc/pull/2133)
- Changed serverName sent in LOGIN packet to include instanceName [2140](https://github.com/microsoft/mssql-jdbc/pull/2140)
### Fixed issues
- Resolved high thread count when using findSocketUsingThreading [2104](https://github.com/microsoft/mssql-jdbc/pull/2104)
- Corrected Activity ID behavior to stay the same for the life of the process, always send Activity ID in PRELOGIN, increment sequence for each new connection and send a unique client ID that persists for duration of process [2136](https://github.com/microsoft/mssql-jdbc/pull/2136)

## [12.3.0] Preview Release
### Added
- Added additional logging info to help debug [2118](https://github.com/microsoft/mssql-jdbc/pull/2118)
- Added SQL query to toString() in SQLServerPreparedStatement [2099](https://github.com/microsoft/mssql-jdbc/pull/2099)
- Added Java 20 support [2097](https://github.com/microsoft/mssql-jdbc/pull/2097)
- Added access token callback class connection string property [2073](https://github.com/microsoft/mssql-jdbc/pull/2073)
### Changed
- Updated azure-identity version [2114](https://github.com/microsoft/mssql-jdbc/pull/2114)
- Updated msal4j version [2102](https://github.com/microsoft/mssql-jdbc/pull/2102)
- Allow failover partner to be tried in case of socket timeout [2100](https://github.com/microsoft/mssql-jdbc/pull/2100)
- Updated supportsLikeEscapeClause() to check for Azure data warehouse [2092](https://github.com/microsoft/mssql-jdbc/pull/2092)
- sp_cursor calls now have table names passed in instead of an empty string [2087](https://github.com/microsoft/mssql-jdbc/pull/2087)
- Updated federated authentication logic to use persistence token cache when fetching token [2079](https://github.com/microsoft/mssql-jdbc/pull/2079)
- Updated supportTransaction method to reflect whether server supports transactions [2075](https://github.com/microsoft/mssql-jdbc/pull/2075)
- Made jdk.net optional OSGi import [2069](https://github.com/microsoft/mssql-jdbc/pull/2069)
- Upgraded to latest OSGi JDBC specification [2017](https://github.com/microsoft/mssql-jdbc/pull/2017)
### Fixed issues
- Fixed missing property value for disableStatmentPooling meta info query [2120](https://github.com/microsoft/mssql-jdbc/pull/2120)
- Fixed typo in access token error message [2119](https://github.com/microsoft/mssql-jdbc/pull/2119)
- Fixed BigDecimal error when values between 0 and 1 are specified [2116](https://github.com/microsoft/mssql-jdbc/pull/2116)
- Fixed lockTimeout not taking effect when redirect mode is set in Azure DB [2110](https://github.com/microsoft/mssql-jdbc/pull/2110)
- Fixed shared timer race condition [2085](https://github.com/microsoft/mssql-jdbc/pull/2085)
- Fixed XA error handling to rethrow XAER_RMFAIL instead of XAER_RMERR [2078](https://github.com/microsoft/mssql-jdbc/pull/2078)
- Fixed issue by accounting for zero meta query results [2074](https://github.com/microsoft/mssql-jdbc/pull/2074)
- Fixed invalid batch inserts when columns provided in insert differs in order from table schema [1992](https://github.com/microsoft/mssql-jdbc/pull/1992)

## [12.2.0] Stable Release
### Added
- Added new connection property datetimeParameterType to specify datatype to use for date/timestamp parameters [1687](https://github.com/microsoft/mssql-jdbc/pull/1687)

### Changed
- Renamed driver DefaultAzureCredential authentication to ActiveDirectoryDefault [2055](https://github.com/microsoft/mssql-jdbc/pull/2055)
- Update to dynamically check for ExtendedSocketOption class [2043](https://github.com/microsoft/mssql-jdbc/pull/2043)
- Upgraded dependency versions [2040](https://github.com/microsoft/mssql-jdbc/pull/2040) [1966](https://github.com/microsoft/mssql-jdbc/pull/1966)
- Misc code cleanup and test fixes [2059](https://github.com/microsoft/mssql-jdbc/pull/2059) [2053](https://github.com/microsoft/mssql-jdbc/pull/2053) [2049](https://github.com/microsoft/mssql-jdbc/pull/2049) [2048](https://github.com/microsoft/mssql-jdbc/pull/2048) [2044](https://github.com/microsoft/mssql-jdbc/pull/2044) [2041](https://github.com/microsoft/mssql-jdbc/pull/2041) [2031](https://github.com/microsoft/mssql-jdbc/pull/2031) [2029](https://github.com/microsoft/mssql-jdbc/pull2029) [2016](https://github.com/microsoft/mssql-jdbc/pull/2016) [2014](https://github.com/microsoft/mssql-jdbc/pull/2014) [1991](https://github.com/microsoft/mssql-jdbc/pull/1991) [1977](https://github.com/microsoft/mssql-jdbc/pull/1977) [1974](https://github.com/microsoft/mssql-jdbc/pull/1974) [1970](https://github.com/microsoft/mssql-jdbc/pull/1970) [1969](https://github.com/microsoft/mssql-jdbc/pull/1969) [1962](https://github.com/microsoft/mssql-jdbc/pull/1962)

### Fixed issues
- Fixed BigDecimal Precision/Scale issue [2051](https://github.com/microsoft/mssql-jdbc/pull/2051)
- Fixed NULL state and 0 error code for SQL exceptions [2018](https://github.com/microsoft/mssql-jdbc/pull/2018)
- Fixed incorrect updateCount [2013](https://github.com/microsoft/mssql-jdbc/pull/2013)
- Fixed Azure Active Directory username cache matching to be case insensitive [1923](https://github.com/microsoft/mssql-jdbc/pull/1923)
- Fixed concurrency issues in encrypt/decrypt obfuscation methods for truststore password [1968](https://github.com/microsoft/mssql-jdbc/pull/1968)
- Fixed Idle Connection recovery so that unprocessedResponseCount isn't over decremented [1989](https://github.com/microsoft/mssql-jdbc/pull/1989)
- Fixed race condition connecting to the wrong SQLServer host in configurable IPv6 [1968](https://github.com/microsoft/mssql-jdbc/pull/1968)

## [12.1.0] Preview Release
### Added
- Added support for access token callback [1940](https://github.com/microsoft/mssql-jdbc/pull/1940)
- Added support for DefaultAzureCredential [1936](https://github.com/microsoft/mssql-jdbc/pull/1936)
- Added support for Java 19 [1929](https://github.com/microsoft/mssql-jdbc/pull/1929)
### Changed
- Driver is Loom friendly [1931](https://github.com/microsoft/mssql-jdbc/pull/1931)
- Managed Identity authentication is achieved with Azure Identity instead [1936](https://github.com/microsoft/mssql-jdbc/pull/1936)
- Updated MSAL and jackson-databind versions [1947](https://github.com/microsoft/mssql-jdbc/pull/1947)
- Updated Azure-Identity version [1941](https://github.com/microsoft/mssql-jdbc/pull/1941)
- Made MSAL an optional dependency [1893](https://github.com/microsoft/mssql-jdbc/pull/1893)
- Added FINE logging for token expiry [1875](https://github.com/microsoft/mssql-jdbc/pull/1875)
- Upgraded junit jupiter [1895](https://github.com/microsoft/mssql-jdbc/pull/1895)
### Fixed issues
- Ensure that batchParamValues is cleared in all cases when executing a batch [1869](https://github.com/microsoft/mssql-jdbc/pull/1869)
- Fixed query cancellation bug [1897](https://github.com/microsoft/mssql-jdbc/pull/1897)
- Fixed callable statement index out of bounds error [1898](https://github.com/microsoft/mssql-jdbc/pull/1898)
- Fixed sonartype warnings [1950](https://github.com/microsoft/mssql-jdbc/pull/1950)
- Fixed check for DONE token when fetching result sets [1943](https://github.com/microsoft/mssql-jdbc/pull/1943)
- Fixed race condition in secure string utility [1948](https://github.com/microsoft/mssql-jdbc/pull/1948)
- Fixed attestation NONE protocol bug to work with all servers and enclave types [1942](https://github.com/microsoft/mssql-jdbc/pull/1942)
- Fixed signed byte comparison [1920](https://github.com/microsoft/mssql-jdbc/pull/1920)

## [11.2.0] Stable Release
### Added
- Added support for caching parameter metadata for Always Encrypted with secure enclaves [1866](https://github.com/microsoft/mssql-jdbc/pull/1866)
- Added explicit dependency for com.microsoft.azure.msal4j (was a transitive dependency in previous releases) [1863](https://github.com/microsoft/mssql-jdbc/pull/1863)

### Changed
- Changed default loginTimeout value to 30s [1885](https://github.com/microsoft/mssql-jdbc/pull/1885)
- Updated dependency versions of com.azure.azure-security-keyvault-keys and com.azure.azure-identity [1863](https://github.com/microsoft/mssql-jdbc/pull/1863)
- Send TDS version 8 in Login7 when in strict mode (encrypt=strict) [1870](https://github.com/microsoft/mssql-jdbc/pull/1870)
- Validate that the serverName field of the connection string does not have an equal sign [1853](https://github.com/microsoft/mssql-jdbc/pull/1853)
### Fixed issues
- Fixed intermittent null prepared statement handle error caused by sp_prepare when used with batch queries. [1886](https://github.com/microsoft/mssql-jdbc/pull/1886)
- Fixed race condition with addressList which may result in IndexOutOfBoundsException when establishing multiple connections [1855](https://github.com/microsoft/mssql-jdbc/pull/1855)
- Updated secure string usage to prepend Initialization Vector into the encrypted bytes so each IV is unique and preserved with its encrypted bytes for later decryption [1858](https://github.com/microsoft/mssql-jdbc/pull/1858)
- Added check for DONE_ERROR status token which may occur from a killed session on the server [1857](https://github.com/microsoft/mssql-jdbc/pull/1857)
- Fixed issue where the driver may assert when canceling a statement [1872](https://github.com/microsoft/mssql-jdbc/pull/1872)

## [11.1.2] Preview Release
### Added
- Added support for caching managed identity tokens [1825](https://github.com/microsoft/mssql-jdbc/pull/1825)
- Added support for caching Always Encrypted parameter metadata [1845](https://github.com/microsoft/mssql-jdbc/pull/1845)
### Changed
- Switched from strings to char arrays for secure string use [1813](https://github.com/microsoft/mssql-jdbc/pull/1813)
- Added check for negotiated ALPN [1818](https://github.com/microsoft/mssql-jdbc/pull/1818)
### Fixed issues
- Fixed double connection issue when enabling TDS 8.0 and SSL by reusing original socket connection [1817](https://github.com/microsoft/mssql-jdbc/pull/1817)
- Fixed unknown token error 0xA3 when selectMethod cursor is used with data classification [1821](https://github.com/microsoft/mssql-jdbc/pull/1821)
- Fixed out-of-bounds error for when a data classification information type is not provided [1847](https://github.com/microsoft/mssql-jdbc/pull/1847)


## [11.1.1] Preview Release
### Added
- Added support for Java 18 [1802](https://github.com/microsoft/mssql-jdbc/pull/1802)
- Added support for bulk insert of null GUID values [1778](https://github.com/microsoft/mssql-jdbc/pull/1778)
- Added ALPN for TDS 8.0 connections [1795](https://github.com/microsoft/mssql-jdbc/pull/1795)
### Changed
- Updated dependency versions of azure-keyvault and azure-identity [1798](https://github.com/microsoft/mssql-jdbc/pull/1798)
- Refactored Idle Connection Resiliency timeout to use existing SharedTimer [1794](https://github.com/microsoft/mssql-jdbc/pull/1794)
### Fixed issues
- Fixed regression with Always Encrypted with secure enclaves [1805](https://github.com/microsoft/mssql-jdbc/pull/1805)


## [11.1.0] Preview Release
### Added
- Added new connection string property prepareMethod to toggle use of sp_prepare [1719](https://github.com/microsoft/mssql-jdbc/pull/1719)
- Added Azure Active Directory tests for Azure Data Explorer using user/password/applicationName [1755](https://github.com/microsoft/mssql-jdbc/pull/1755)
- Added check for MSAL library when attempting ActiveDirectoryServicePrincipal authentication [1759](https://github.com/microsoft/mssql-jdbc/pull/1759)
- Added new encrypt options for TDSS support [1757](https://github.com/microsoft/mssql-jdbc/pull/1757)
- Added Configurable IPv6 Support [1766](https://github.com/microsoft/mssql-jdbc/pull/1766)
- Added serverCertificate connection property for encrypt=strict [1773](https://github.com/microsoft/mssql-jdbc/pull/1773)
- Added encrypt utility to obfuscate password strings [1780](https://github.com/microsoft/mssql-jdbc/pull/1780)
- Added option for NONE attestation protocol [1779](https://github.com/microsoft/mssql-jdbc/pull/1779)

### Changed
- Simplified traceID creation in DataSource and PooledConnection [1747](https://github.com/microsoft/mssql-jdbc/pull/1747)
- Refactored SQLServerColumnEncryptionAzureKeyVaultProvider usage in SQLServerConnection [1774](https://github.com/microsoft/mssql-jdbc/pull/1774)
### Fixed issues
- Removed extra call to executeCommand() within connectionCommand() [1754](https://github.com/microsoft/mssql-jdbc/pull/1754)
- Fixed warnings for Implicit narrowing conversion in compound assignment [1758](https://github.com/microsoft/mssql-jdbc/pull/1758)
- Added check for MSAL library when attempting ActiveDirectoryServicePrincipal authentication [1759](https://github.com/microsoft/mssql-jdbc/pull/1759)
- Fixed Managed Identity retry interval to exponential backoff properly [1770](https://github.com/microsoft/mssql-jdbc/pull/1770)


## [10.2.0] Stable Release
### Added
- Support for datetimeoffset with sql_variant [1673](https://github.com/microsoft/mssql-jdbc/pull/1673)
- Canonical host name resolution when realm is provided in connection string [1730](https://github.com/microsoft/mssql-jdbc/pull/1730)
### Changed
- Changed certificate validation behavior to validate when encryption is negotiated from either the client or the server side, not just the client side [1731](https://github.com/microsoft/mssql-jdbc/pull/1731)
- Enclave Provider to use non blocking /dev/urandom [1734](https://github.com/microsoft/mssql-jdbc/pull/1734)
- Updated azure dependancy versions to address vulnerability issues[1733](https://github.com/microsoft/mssql-jdbc/pull/1733)
- Updated Bouncy Castle version [1735](https://github.com/microsoft/mssql-jdbc/pull/1735)
### Fixed
- Fixed issues detected by SonarQube [1739](https://github.com/microsoft/mssql-jdbc/pull/1739)

## [10.1.0] Preview Release
### Added
- Fix for Idle Connection Resiliency for Azure AD Authentication [1706](https://github.com/microsoft/mssql-jdbc/pull/1706)
- Retry for intermittent java NativeSeedGenerator [1705](https://github.com/microsoft/mssql-jdbc/pull/1705)
- Default encryption to true [1697](https://github.com/microsoft/mssql-jdbc/pull/1697)
- Fix for Azure AD interactive authentication timeout [1696](https://github.com/microsoft/mssql-jdbc/pull/1696)
### Changed
- Deprecated AADSecurePrincipalId/AADSecurePrincipalSecret [1693](https://github.com/microsoft/mssql-jdbc/pull/1693)
### Fixed issues
- Fixed TDSParser stuck on TDS_COLMETADATA issue [#1662] (https://github.com/microsoft/mssql-jdbc/pull/1662)
- Fixed conversion of LocalDateTime and LocalTime to String in Bulk Copy [#1640] (https://github.com/microsoft/mssql-jdbc/pull/1640)

## [9.5.0] Preview Release
### Added
- Idle Connection Resiliency Feature [1669](https://github.com/microsoft/mssql-jdbc/pull/1669)
- Fix for Bulkcopy multibyte characters in char/vchar columns [1671](https://github.com/microsoft/mssql-jdbc/pull/1671)
- Java 17 support [1676](https://github.com/microsoft/mssql-jdbc/pull/1676)
- Added logging when deriving realm [1672](https://github.com/microsoft/mssql-jdbc/pull/1672)
- Added check for closed statement to registerColumnEncryptionKeyStoreProvidersOnStatement [1644](https://github.com/microsoft/mssql-jdbc/pull/1644)
- Added 42108 and 42109 to transient error list [1643](https://github.com/microsoft/mssql-jdbc/pull/1643)
### Changed
- Updated MD4 based on Bouncy Castle implementation [1665](https://github.com/microsoft/mssql-jdbc/pull/1665)
- Updated mssql-jdbc_auth_LICENSE [1663](https://github.com/microsoft/mssql-jdbc/pull/1663)
### Fixed issues
- Fixed and issue where Statement.closeOnCompletion() would cause a Null Pointer Exeception [1639](https://github.com/microsoft/mssql-jdbc/pull/1639)
- Fixed conversion of LocalDateTime and LocalTime to String in Bulk Copy [1640](https://github.com/microsoft/mssql-jdbc/pull/1640)


## [9.4.0] Stable Release
### Added
- Added JAVA 16 support [#1579](https://github.com/microsoft/mssql-jdbc/pull/1579)
- Added optional realm connection string property for Kerberos authenticatoin [#1581](https://github.com/microsoft/mssql-jdbc/pull/1581)
- Added support for multiple, successive connections using AKV provider [#1594](https://github.com/microsoft/mssql-jdbc/pull/1594)
- Updated error messages for Enclave exceptions with forward link to troubleshooting guide [#1585](https://github.com/microsoft/mssql-jdbc/pull/1585)
- Added driver version to the database during prelogin [#1583](https://github.com/microsoft/mssql-jdbc/pull/1583)
- Append MSAL exception error msg to error string [#1576](https://github.com/microsoft/mssql-jdbc/pull/1576)
- Send client process ID to server on Java 9+ [#1595](https://github.com/microsoft/mssql-jdbc/pull/1595)
- Removed dependency to org.hamcrest [#1596](https://github.com/microsoft/mssql-jdbc/pull/1596)
- Updated dependency versions for azure-identity, azure-security-keyvault-keys, adal4j, gson, antlr, and bouncycastle [#1613](https://github.com/Microsoft/mssql-jdbc/pull/1613)
- Removed Java 9-specific class references from the Java 8 jar [#1626](https://github.com/microsoft/mssql-jdbc/pull/1626)
- Updated dependencies versions and upgraded to Gradle version 7 [#1627](https://github.com/microsoft/mssql-jdbc/pull/1627)
- Fixed memory leak issue [#1633](https://github.com/microsoft/mssql-jdbc/pull/1633)

### Fixed issues
- Fixed an issue where batch fails when always encrypted is enabled in connection string and clearParameters was called [#1578](https://github.com/microsoft/mssql-jdbc/pull/1578)

## [9.3.1] Preview Release
### Added
- Added replication connection option [#1566](https://github.com/microsoft/mssql-jdbc/pull/1566)

### Fixed issues
- Fixed an issue where `trustStorePassword` is null when using applicationIntent=ReadOnly [#1565](https://github.com/microsoft/mssql-jdbc/pull/1565)
- Fixed an issue where redirected token contains named instance in servername [#1568](https://github.com/microsoft/mssql-jdbc/pull/1568)

## [9.3.0] Preview Release
### Added
- Added Open Connection Retry feature [#1535](https://github.com/microsoft/mssql-jdbc/pull/1535)
- Added server recognition for Azure Synapse serverless SQL pool, and Azure SQL Edge [#1543](https://github.com/microsoft/mssql-jdbc/pull/1543)

### Fixed issues
- Fixed potential integer overflow in TDSWriter.writeString() [#1531](https://github.com/microsoft/mssql-jdbc/pull/1531)

## [9.2.1] HotFix & Stable Release
### Fixed issues
- Fixed an issue with client secret being empty during ActiveDirectoryServicePrincipal authentication in Azure environment. [#1519](https://github.com/microsoft/mssql-jdbc/pull/1519)

## [9.2.0] Stable Release
### Added
- Added logic to handle multi-factor authentication timeouts during ActiveDirectoryInteractive authentication [#1488](https://github.com/microsoft/mssql-jdbc/pull/1488)

### Fixed issues
- Fixed an issue with high memory allocation during bulk copy [#1475](https://github.com/microsoft/mssql-jdbc/pull/1475)

## [9.1.1] Preview Release
### Added
- Added maxResultBuffer connection property [1431](https://github.com/microsoft/mssql-jdbc/pull/1431)
- Added support for Service Principal Authentication [1456](https://github.com/microsoft/mssql-jdbc/pull/1456)
- Added support for Azure Active Directory Interactive Authentication [1464](https://github.com/microsoft/mssql-jdbc/pull/1464)

### Changed
- Enabled useBulkCopyForBatchInsert against non Azure SQL Data Warehouse servers [#1465](https://github.com/microsoft/mssql-jdbc/pull/1465)

## [9.1.0] Preview Release
### Added
- Added support for already connected sockets when using custom socket factory [1420](https://github.com/microsoft/mssql-jdbc/pull/1420)
- Added JAVA 15 support [#1434](https://github.com/microsoft/mssql-jdbc/pull/1434)
- Added LocalDateTime and OffsetDateTime support in CallableStatement [1393](https://github.com/microsoft/mssql-jdbc/pull/1393)
- Added new endpoints to the list of trusted Azure Key Vault endpoints [#1445](https://github.com/microsoft/mssql-jdbc/pull/1445)

### Fixed issues
- Fixed an issue with column ordinal mapping not being sorted when using bulk copy [#1406](https://github.com/microsoft/mssql-jdbc/pull/1406)
- Fixed PooledConnectionTest to catch exceptions from threads [#1409](https://github.com/microsoft/mssql-jdbc/pull/1409)
- Fixed an issue with bulk copy when inserting non-unicode multibyte strings [#1421](https://github.com/microsoft/mssql-jdbc/pull/1421)
- Fixed intermittent deadlock issue in DBMetadatatest [#1423](https://github.com/microsoft/mssql-jdbc/pull/1423)
- Fixed Gradle exclude tags [#1424](https://github.com/microsoft/mssql-jdbc/pull/1424)
- Fixed an issue with SQLServerBulkCSVFileRecord ignoring empty trailing columns when using setEscapeColumnDelimitersCSV() API [#1438](https://github.com/microsoft/mssql-jdbc/pull/1438)

### Changed
- Changed visibility of SQLServerBulkBatchInsertRecord to package-private [#1408](https://github.com/microsoft/mssql-jdbc/pull/1408)
- Upgraded to the latest Azure Key Vault libraries [#1413](https://github.com/microsoft/mssql-jdbc/pull/1413)
- Updated API version when using MSI authentication [#1418](https://github.com/microsoft/mssql-jdbc/pull/1418)
- Enabled Azure Active Directory integrated authentication tests on non-Windows clients [#1425](https://github.com/microsoft/mssql-jdbc/pull/1425)
- Updated the driver to remove clientKeyPassword from memory [#1428](https://github.com/microsoft/mssql-jdbc/pull/1428)
- Updated SQLServerPreparedStatement.getMetaData() to retain exception details [#1430](https://github.com/microsoft/mssql-jdbc/pull/1430)
- Made ADALGetAccessTokenForWindowsIntegrated thread-safe [#1441](https://github.com/microsoft/mssql-jdbc/pull/1441)

## [8.4.1] HotFix & Stable Release
### Fixed issues
- Fixed issue with SQLServerConnectionPoolProxy not being compatible with `delayLoadingLobs`. [#1403](https://github.com/microsoft/mssql-jdbc/pull/1403)
- Fixed a potential `NullPointerException` issue with `delayLoadingLobs`. [#1403](https://github.com/microsoft/mssql-jdbc/pull/1403)
- Fixed issue with decrypting column encryption keys using Windows Certificate Store.

## [8.4.0] Stable Release
### Added
- Added support for sensitivity ranking when using SQL Data Discovery and Classification [#1338](https://github.com/microsoft/mssql-jdbc/pull/1338) [#1373](https://github.com/microsoft/mssql-jdbc/pull/1373)
- Added SQLServerDatabaseMetaData.getDatabaseCompatibilityLevel() API to return the database compatibility level [#1345](https://github.com/microsoft/mssql-jdbc/pull/1345)
- Added support for Azure SQL DNS Caching [#1357](https://github.com/microsoft/mssql-jdbc/pull/1357)

### Fixed issues
- Fixed an issue with DatabaseMetaData.getColumns() intermittently returning table column descriptions in incorrect order [#1348](https://github.com/microsoft/mssql-jdbc/pull/1348)
- Fixed an issue with spatial datatypes casting error when Always Encrypted is enabled [#1353](https://github.com/microsoft/mssql-jdbc/pull/1353)
- Fixed an issue with DatabaseMetaData.getColumns() not returning correct type for IS_AUTOINCREMENT and IS_GENERATEDCOLUMN against Azure Data Warehouse [#1356](https://github.com/microsoft/mssql-jdbc/pull/1356)
- Fixed an issue with Geography.STAsBinary() and Geometry.STAsBinary() returning WKB format instead of CLR format [#1364](https://github.com/microsoft/mssql-jdbc/pull/1364)
- Fixed an issue with allowing non-MSSQL ResultSets to bulk copy DateTimeOffset [#1365](https://github.com/microsoft/mssql-jdbc/pull/1365)
- Fixed issues identified by SonarQube [#1369](https://github.com/microsoft/mssql-jdbc/pull/1369)
- Fixed an issue with batch insertion failing when Always Encrypted is enabled [#1378](https://github.com/microsoft/mssql-jdbc/pull/1378)

### Changed
- Updated Gradle build file to fix Azure pipelines [#1359](https://github.com/microsoft/mssql-jdbc/pull/1359)
- Added database name to Always Encrypted enclave caching key [#1388](https://github.com/microsoft/mssql-jdbc/pull/1388)
- Added functionality to validate both certificate beginning and expiration dates when creating encrypted connection [#1394](https://github.com/microsoft/mssql-jdbc/pull/1394)

## [8.3.1] Preview Release
### Added
- Added delayed durability option to SQLServerConnection.commit() [#1310](https://github.com/microsoft/mssql-jdbc/pull/1310)
- Introduced SQLServerBulkCSVFileRecord.setEscapeColumnDelimitersCSV() to escape delimiters and double quotes when using bulk copy to load from CSV files [#1312](https://github.com/microsoft/mssql-jdbc/pull/1312)
- Added certificate expiry validation when using Always Encrypted with secure enclaves feature [#1321](https://github.com/microsoft/mssql-jdbc/pull/1321)
- Added SQL State to Exception when connection is closed [#1326](https://github.com/microsoft/mssql-jdbc/pull/1326)
- Introduced extended bulk copy support against Azure Data Warehouse [#1331](https://github.com/microsoft/mssql-jdbc/pull/1331)
- Introduced 'delayLoadingLobs' connection property to provide backward compatibility when streaming LOBs [#1336](https://github.com/microsoft/mssql-jdbc/pull/1336)

### Fixed issues
- Fixed an issue with MSI authentication failing due to expiry date format mismatch [#1308](https://github.com/microsoft/mssql-jdbc/pull/1308)
- Fixed an issue with streams not getting closed when using Always Encrypted with secure enclaves feature [#1315](https://github.com/microsoft/mssql-jdbc/pull/1315)
- Fixed an issue with retrieving SQL VARIANT as its underlying type [#1320](https://github.com/microsoft/mssql-jdbc/pull/1320)
- Fixed issues with the driver not being JAVA 8 compliant [#1328](https://github.com/microsoft/mssql-jdbc/pull/1328)
- Fixed an issue with PreparedStatement when inserting large spatial data types [#1337](https://github.com/microsoft/mssql-jdbc/pull/1337)

### Changed
- Updated driver and test dependencies [#1294](https://github.com/microsoft/mssql-jdbc/pull/1294), [#1313](https://github.com/microsoft/mssql-jdbc/pull/1313)
- Improved exception message when connecting to redirection-enabled Azure server [#1311](https://github.com/microsoft/mssql-jdbc/pull/1311)
- Improved performance when parsing connection string [#1317](https://github.com/microsoft/mssql-jdbc/pull/1317)
- Updated the driver to throw a warning when TLS version lower than 1.2 is negotiated [#1322](https://github.com/microsoft/mssql-jdbc/pull/1322)
- Removed unused code [#1330](https://github.com/microsoft/mssql-jdbc/pull/1330)

## [8.3.0] Preview Release
### Added
- Added connection properties to specify custom SocketFactory [#1217](https://github.com/Microsoft/mssql-jdbc/pull/1217)
- Added support for Client Certificate Authentication [#1284](https://github.com/microsoft/mssql-jdbc/pull/1284)
- Added support for JAVA 14 [#1290](https://github.com/microsoft/mssql-jdbc/pull/1290)
- Added support for authentication to Azure Key Vault using Managed Identity [#1286](https://github.com/microsoft/mssql-jdbc/pull/1286)

### Fixed issues
- Fixed an issue with escaping curly brackets in connection string [#1251](https://github.com/microsoft/mssql-jdbc/pull/1251)
- Fixed a warning when retrieving Operating System information from SQL Server Linux when using distributed transactions [#1279](https://github.com/microsoft/mssql-jdbc/pull/1279)

### Changed
- Updated Gradle dependencies [#1244](https://github.com/microsoft/mssql-jdbc/pull/1244)
- Updated SQLServerPreparedStatement.setObject() to retrieve TVP name from SQLServerDataTable [#1282](https://github.com/microsoft/mssql-jdbc/pull/1282)

## [8.2.2] HotFix & Stable Release
### Added
- Added an option to configure the list of trusted Azure Key Vault endpoints [#1285](https://github.com/microsoft/mssql-jdbc/pull/1285)

## [8.2.1] HotFix & Stable Release
### Fixed issues
- Fixed a potential NullPointerException issue when retrieving data as java.time.LocalTime or java.time.LocalDate type with SQLServerResultSet.getObject() [#1250](https://github.com/microsoft/mssql-jdbc/pull/1250) 

## [8.2.0] Stable Release
### Added
- Added new tests for Always Encrypted with secure enclaves feature [#1166](https://github.com/microsoft/mssql-jdbc/pull/1166)
- Added backwards compatibility for calling SQLServerClob.length() on nvarchar columns [#1214](https://github.com/microsoft/mssql-jdbc/pull/1214)

### Fixed issues
- Fixed an issue with potentially creating more enclave sessions than needed [#1208](https://github.com/microsoft/mssql-jdbc/pull/1208)
- Fixed an issue with InputStream closing when calling SQLServerBlob.length() on an `image` column [#1214](https://github.com/microsoft/mssql-jdbc/pull/1214)
- Fixed a potential performance issue created from trailing spaces in PreparedStatement queries [#1215](https://github.com/microsoft/mssql-jdbc/pull/1215)
- Fixed an issue with native Always Encrypted calls not being synchronized [#1220](https://github.com/microsoft/mssql-jdbc/pull/1220)
- Fixed issues identified by SonarQube [#1226](https://github.com/microsoft/mssql-jdbc/pull/1226), Semmle [#1234](https://github.com/microsoft/mssql-jdbc/pull/1234), and CredScanner [#1237](https://github.com/microsoft/mssql-jdbc/pull/1237)

### Changed
- Updated com.microsoft.rest:client-runtime to its latest version [#1235](https://github.com/microsoft/mssql-jdbc/pull/1235)
- Removed shaded jars [#1239](https://github.com/microsoft/mssql-jdbc/pull/1239)

## [8.1.1] Preview Release
### Added
- Added more tests to improve code coverage for Always Encrypted with secure enclaves feature [#1186](https://github.com/microsoft/mssql-jdbc/pull/1186)
- Added certificate and enclave session caching for Always Encrypted with secure enclaves feature [#1189](https://github.com/microsoft/mssql-jdbc/pull/1189)

### Fixed issues
- Fixed a potential NullPointerException in SQLServerDataColumn.equals() [#1168](https://github.com/microsoft/mssql-jdbc/pull/1168)
- Fixed an issue with BulkCopy when source is unicode char/varchar and destination is nchar/nvarchar [#1193](https://github.com/microsoft/mssql-jdbc/pull/1193)
- Fixed an issue with SQLServerDatabaseMetaData.getColumns() only returning the first column against Azure SQL Data Warehouse [#1197](https://github.com/microsoft/mssql-jdbc/pull/1197)
- Fixed an issue with SQLServerDatabaseMetaData.getImportedKeys() failing against Azure SQL Data Warehouse [#1205](https://github.com/microsoft/mssql-jdbc/pull/1205)

### Changed
- Made internal model public for SQLServerSpatialDatatype class [#1169](https://github.com/microsoft/mssql-jdbc/pull/1169)
- Updated ISQLServerBulkData APIs to throw SQLException instead of SQLServerException [#1187](https://github.com/microsoft/mssql-jdbc/pull/1187)
- Changed SQLServerConnection.state to volatile [#1194](https://github.com/microsoft/mssql-jdbc/pull/1194)
- Optimized temporal datatype getter methods by replacing Calendar with LocalDatetime [#1200](https://github.com/microsoft/mssql-jdbc/pull/1200)
- Updated driver and test dependencies [#1203](https://github.com/microsoft/mssql-jdbc/pull/1203)

## [8.1.0] Preview Release
### Added
- Added ISQLServerBulkData to remove implementation details from ISQLServerBulkRecord [#1099](https://github.com/microsoft/mssql-jdbc/pull/1099)
- Added support for Azure national clouds when using Azure Key Vault [#1130](https://github.com/microsoft/mssql-jdbc/pull/1130)
- Implemented hashCode() and equals() APIs for SQLServerDataTable and SQLServerDataColumn [#1146](https://github.com/Microsoft/mssql-jdbc/pull/1146)
- Added support for JAVA 13 [#1151](https://github.com/Microsoft/mssql-jdbc/pull/1151)
- Added support for Always Encrypted with Secure Enclaves [#1155](https://github.com/Microsoft/mssql-jdbc/pull/1155)

### Fixed Issues
- Fixed Geography.STAsBinary() returning null for a single point [#1074](https://github.com/microsoft/mssql-jdbc/pull/1074)
- Fixed DatabaseMetaData.getImportedKeys() returning duplicate rows [#1092](https://github.com/microsoft/mssql-jdbc/pull/1092)
- Fixed issue with truststore password being removed too early for XA connections [#1133](https://github.com/microsoft/mssql-jdbc/pull/1133)
- Fixed issue with SQLServerDatabaseMetada.getColumns() not escaping wildcard characters [#1138](https://github.com/microsoft/mssql-jdbc/pull/1138)
- Removed extra spaces in SQLServerDatabaseMetaData.getNumericFunctions() and SQLServerDatabaseMetaData.getStringFunctions() return values [#1117](https://github.com/microsoft/mssql-jdbc/pull/1117)

### Changed
- Improved performance of column name lookups [#1066](https://github.com/microsoft/mssql-jdbc/pull/1066)
- Test improvements [#1100](https://github.com/microsoft/mssql-jdbc/pull/1100)
- Updated issue templates [#1148](https://github.com/microsoft/mssql-jdbc/pull/1148)
- Improved performance of CallableStatement and ParameterMetaData when using procedure names that contain wildcard characters [#1149](https://github.com/microsoft/mssql-jdbc/pull/1149)
- Updated CI to use SQL Server 2012 instead of 2008R2 [#1153](https://github.com/microsoft/mssql-jdbc/pull/1153)

## [7.4.1] HotFix & Stable Release
### Fixed Issues
- Reverted [#1025](https://github.com/Microsoft/mssql-jdbc/pull/1025) as it contains breaking changes. This removes `hashCode()` and `equals()` APIs from `SQLServerDataTable` and `SQLServerDataColumn`.

## [7.4.0] Stable Release
### Fixed Issues
- Fixed issues reported by Static Analysis Tool - SonarQube [#1077](https://github.com/Microsoft/mssql-jdbc/pull/1077) [#1103](https://github.com/Microsoft/mssql-jdbc/pull/1103)
- Fixed issues with array bound checking in 'useFmtOnly' implementation [#1094](https://github.com/Microsoft/mssql-jdbc/pull/1094)
### Changed
- Performance improvements [#1075](https://github.com/Microsoft/mssql-jdbc/pull/1075)
- Changed NTLM Authentication implementation to not store password in plain text [#1095](https://github.com/Microsoft/mssql-jdbc/pull/1095) [#1108](https://github.com/Microsoft/mssql-jdbc/pull/1108)
- Updated the Maven dependency of 'Java Client Runtime for AutoRest' to 1.6.10 version of the library [#1097](https://github.com/Microsoft/mssql-jdbc/pull/1097)
- Changed NTLM Authentication error strings [#1105](https://github.com/Microsoft/mssql-jdbc/pull/1105)

## [7.3.1] Preview Release
### Added
- Added support for NTLM Authentication [#998](https://github.com/Microsoft/mssql-jdbc/pull/998)
- Added new connection property 'useFmtOnly' to retrieve parameter metadata [#1044](https://github.com/Microsoft/mssql-jdbc/pull/1044)
- Added support for JDK 12 with an additional "jre12" JAR [#1050](https://github.com/Microsoft/mssql-jdbc/pull/1050)
- Added 'keyVaultProviderClientId' and 'keyVaultProviderClientKey' connection properties to enhance Always Encrypted usability [#902](https://github.com/Microsoft/mssql-jdbc/pull/902)
- Implemented `hashCode()` and `equals()` APIs for `SQLServerDataTable` and `SQLServerDataColumn` [#1025](https://github.com/Microsoft/mssql-jdbc/pull/1025)
- Added Maven Shade plugin configuration to package the driver jars in uber-jars [#1043](https://github.com/Microsoft/mssql-jdbc/pull/1043) [#1078](https://github.com/Microsoft/mssql-jdbc/pull/1078) [#1081](https://github.com/Microsoft/mssql-jdbc/pull/1081)

### Fixed Issues
- Fixed `DatabaseMetadata.getColumns()` API to return `ResultSet` as per JDBC 4.3 Specifications [#1016](https://github.com/Microsoft/mssql-jdbc/pull/1016)
- Fixed issue with invalid Spatial data types by marking them valid by default [#1035](https://github.com/microsoft/mssql-jdbc/pull/1035)
- Fixed issues with Login Timeout not getting applied appropriately [#1049](https://github.com/Microsoft/mssql-jdbc/pull/1049)
- Fixed `SharedTimer` implementation to use class level lock for thread safety [#1046](https://github.com/Microsoft/mssql-jdbc/pull/1046)
- Fixed issues with `SQLServerDatabaseMetadata.getMaxConnections()` API query [#1009](https://github.com/Microsoft/mssql-jdbc/pull/1009)
- Fixed issues with next `ResultSet` being consumed when reading warnings [#991](https://github.com/Microsoft/mssql-jdbc/pull/991)
- Fixed exception handling in `SQLServerPreparedStatement` to make it consistent with `SQLServerStatement` [#1003](https://github.com/Microsoft/mssql-jdbc/pull/1003)
- Fixed misleading exception message in `SQLServerCallableStatement` implementation [#1064](https://github.com/Microsoft/mssql-jdbc/pull/1064)
- JUnit Test fixes and improvements [#994](https://github.com/Microsoft/mssql-jdbc/pull/994) [#1004](https://github.com/Microsoft/mssql-jdbc/pull/1004) [#1005](https://github.com/Microsoft/mssql-jdbc/pull/1005) [#1006](https://github.com/Microsoft/mssql-jdbc/pull/1006) [#1008](https://github.com/Microsoft/mssql-jdbc/pull/1008) [#1015](https://github.com/Microsoft/mssql-jdbc/pull/1015) [#1017](https://github.com/Microsoft/mssql-jdbc/pull/1017) [#1019](https://github.com/Microsoft/mssql-jdbc/pull/1019) [#1027](https://github.com/Microsoft/mssql-jdbc/pull/1027) [#1032](https://github.com/Microsoft/mssql-jdbc/pull/1032) [#1034](https://github.com/Microsoft/mssql-jdbc/pull/1034) [#1036](https://github.com/Microsoft/mssql-jdbc/pull/1036) [#1041](https://github.com/Microsoft/mssql-jdbc/pull/1041) [#1047](https://github.com/Microsoft/mssql-jdbc/pull/1047) [#1060](https://github.com/Microsoft/mssql-jdbc/pull/1060)

### Changed
- Improved performance of driver by continuously cleaning up `ActivityIds` stored in internal Map [#1020](https://github.com/Microsoft/mssql-jdbc/pull/1020)
- Improved performance by removing `Enum.values()` calls to avoid unnecessary array cloning [#1065](https://github.com/Microsoft/mssql-jdbc/pull/1065)
- Improved performance of `SQLServerDataTable.internalAddRow()` function [#990](https://github.com/Microsoft/mssql-jdbc/pull/990)

## [7.3.0] Preview Release
### Added
- Added support in SQLServerBulkCopy to allow Pooled/XA Connection instances during object creation [#968](https://github.com/Microsoft/mssql-jdbc/pull/968)
- Added support for FLOAT data type for bulk copy operation when using RowSet [#986](https://github.com/Microsoft/mssql-jdbc/pull/986)

### Fixed Issues
- Fixed a possible Statement leak in SQLServerConnection.isValid() API [#955](https://github.com/Microsoft/mssql-jdbc/pull/955)
- Fixed rounding behavior when inserting datetime values into SQL Server version 2016 and later [#962](https://github.com/Microsoft/mssql-jdbc/pull/962)
- Fixed SQLServerConnection.abort() API behavior to clear resources consistently [#983](https://github.com/Microsoft/mssql-jdbc/pull/983)
- Fixed SQLServerConnection documentation [#984](https://github.com/Microsoft/mssql-jdbc/pull/984)
- Fixed SQL Exception Error State length to respect SQLSTATE Standards [#977](https://github.com/Microsoft/mssql-jdbc/pull/977)

### Changed
- Refactored SELECT_METHOD in SQLServerConnection to not fetch the same connection property twice [#987](https://github.com/Microsoft/mssql-jdbc/pull/987)
- Improved SQLServerParameterMetadata API implementations and code coverage [#973](https://github.com/Microsoft/mssql-jdbc/pull/973)

## [7.2.1] HotFix & Stable Release
### Fixed Issues
- Fixed parsing issues with certain parameterized queries [#950](https://github.com/Microsoft/mssql-jdbc/pull/950)

## [7.2.0] Stable Release
### Added
- Added Azure Pipelines CI configuration to trigger Windows Client testing with SQL Server 2017 and SQL Server 2008 R2 [#940](https://github.com/Microsoft/mssql-jdbc/pull/940)

### Fixed Issues
- Fixed issue with ThreadPoolExecutor thread preventing JVM from exiting [#944](https://github.com/Microsoft/mssql-jdbc/pull/944)
- Fixed issues reported by Static Analysis Tool - SonarQube [#928](https://github.com/Microsoft/mssql-jdbc/pull/928) [#930](https://github.com/Microsoft/mssql-jdbc/pull/930) [#933](https://github.com/Microsoft/mssql-jdbc/pull/933)
- Fixed Timestamp comparison with "Thai" locale in DataTypesTest [#941](https://github.com/Microsoft/mssql-jdbc/pull/941)

### Changed
- Changed timeout request handling implementation to use SharedTimer [#920](https://github.com/Microsoft/mssql-jdbc/pull/920)
- Removed Appveyor CI and updated Travis CI configuration [#940](https://github.com/Microsoft/mssql-jdbc/pull/940)

## [7.1.4] Preview Release
### Added
- Added APIs for DataSourceFactory and OSGI Framework [#700](https://github.com/Microsoft/mssql-jdbc/pull/700)
- Added support for OffsetDateTime to be passed as 'type' in ResultSet.getObject() [#830](https://github.com/Microsoft/mssql-jdbc/pull/830)
- Added support for Active Directory MSI Authentication [#838](https://github.com/Microsoft/mssql-jdbc/pull/838)
- Added more datatype tests to JUnit test suite [#878](https://github.com/Microsoft/mssql-jdbc/pull/878) [#916](https://github.com/Microsoft/mssql-jdbc/pull/916)
- Added an option to perform JUnit testing against Azure Data Warehouse [#903](https://github.com/Microsoft/mssql-jdbc/pull/903)
- Added new APIs to retrieve SQL Server error information received with SQLServerException [#905](https://github.com/Microsoft/mssql-jdbc/pull/905)

### Fixed Issues
- Fixed issue with java.time.OffsetDateTime value sent to the server being affected by the default timezone [#831](https://github.com/Microsoft/mssql-jdbc/pull/831)
- Fixed SSL certificate validation to respect wildcards [#836](https://github.com/Microsoft/mssql-jdbc/pull/836)
- Fixed Bulk Copy for batch insert operation to not error out against specific datatypes [#912](https://github.com/Microsoft/mssql-jdbc/pull/912)

### Changed
- Fixed synchronization on a non-final field [#860](https://github.com/Microsoft/mssql-jdbc/pull/860)
- Removed hardcoded error messages from test file [#904](https://github.com/Microsoft/mssql-jdbc/pull/904)
- Updated Issue and Pull Request templates [#906](https://github.com/Microsoft/mssql-jdbc/pull/906)
- Updated JUnit tests by closing all resources consistently and updated Maven dependency versions to latest [#919](https://github.com/Microsoft/mssql-jdbc/pull/919)

## [7.1.3] Preview Release
### Added
- Added a new SQLServerMetaData constructor for string values of length greater than 4000 [#876](https://github.com/Microsoft/mssql-jdbc/pull/876)

### Fixed Issues
- Fixed an issue with Geography.point() having coordinates reversed [#853](https://github.com/Microsoft/mssql-jdbc/pull/853)
- Fixed intermittent test failures [#854](https://github.com/Microsoft/mssql-jdbc/pull/854)  [#862](https://github.com/Microsoft/mssql-jdbc/pull/862) [#888](https://github.com/Microsoft/mssql-jdbc/pull/888)
- Fixed an issue with setAutoCommit() leaving a transaction open when running against Azure SQL Data Warehouse [#881](https://github.com/Microsoft/mssql-jdbc/pull/881)

### Changed
- Changed query timeout logic to use a single thread [#842](https://github.com/Microsoft/mssql-jdbc/pull/842)
- Code cleanup [#857](https://github.com/Microsoft/mssql-jdbc/pull/857) [#873](https://github.com/Microsoft/mssql-jdbc/pull/873)
- Removed populating Lobs when calling ResultSet.wasNull() [#875](https://github.com/Microsoft/mssql-jdbc/pull/875)
- Improved retry logic for intermittent TLS1.2 issue when establishing a connection [#882](https://github.com/Microsoft/mssql-jdbc/pull/882)

## [7.1.2] Preview Release
### Added
- Added support for JDK 11 [#824](https://github.com/Microsoft/mssql-jdbc/pull/824) [#837](https://github.com/Microsoft/mssql-jdbc/pull/837) [#807](https://github.com/Microsoft/mssql-jdbc/pull/807)
- Updated SQL keywords in DatabaseMetaData [#829](https://github.com/Microsoft/mssql-jdbc/pull/829)
- Improvements in DatabaseMetadata to prevent Statement leaks and enhance Statement caching [#806](https://github.com/Microsoft/mssql-jdbc/pull/806)

### Fixed Issues
- Fixed slf4j warning message in tests [#841](https://github.com/Microsoft/mssql-jdbc/pull/841)
- Fixed potential NullPointerException in logException() [#844](https://github.com/Microsoft/mssql-jdbc/pull/844)
- Fixed intermittent failures in JUnit - LobsTest [#827](https://github.com/Microsoft/mssql-jdbc/pull/827)
- Fixed useBulkCopyForBatchInserts API to respect Statement timeout value [#817](https://github.com/Microsoft/mssql-jdbc/pull/817)

### Changed
- Updated JUnit tests to remove hard-coded names [#809](https://github.com/Microsoft/mssql-jdbc/pull/809)
- Removed illegal reflection access in Kerberos Authentication [#839](https://github.com/Microsoft/mssql-jdbc/pull/839)
- Enabled non-running JUnit tests [#847](https://github.com/Microsoft/mssql-jdbc/pull/847)
- Updated Clobs to use StandardCharsets.US_ASCII instead of hard-coded string [#855](https://github.com/Microsoft/mssql-jdbc/pull/855)
- Code cleanup [#821](https://github.com/Microsoft/mssql-jdbc/pull/821) [#825](https://github.com/Microsoft/mssql-jdbc/pull/825)

## [7.1.1] Preview Release
### Added
- Added streaming capabilities for Clob.getAsciiStream() [#799](https://github.com/Microsoft/mssql-jdbc/pull/799)

### Fixed Issues
- Fixed a bug where calling length() after obtaining a stream would close the stream for Clobs/NClobs [#799](https://github.com/Microsoft/mssql-jdbc/pull/799)
- Fixed Clob/NClob encoding issues [#799](https://github.com/Microsoft/mssql-jdbc/pull/799)
- Fixed issues in Bulk Copy exception handling [#801](https://github.com/Microsoft/mssql-jdbc/pull/801)
- Fixed closeable resource leaks in JUnit tests [#797](https://github.com/Microsoft/mssql-jdbc/pull/797)
- Fixed issues with apostrophe being passed in table name [#780](https://github.com/Microsoft/mssql-jdbc/pull/780)
- Fixed statement leaks and improved exception handling in SQLServerParameterMetadata [#780](https://github.com/Microsoft/mssql-jdbc/pull/780)

### Changed
- Changed error message to be thrown when data out of range for DECIMAL/NUMERIC types [#796](https://github.com/Microsoft/mssql-jdbc/pull/796)

## [7.1.0] Preview Release
### Added
- Added support for LocalDate, LocalTime and LocalDateTime to be passed as 'type' in ResultSet.getObject() [#749](https://github.com/Microsoft/mssql-jdbc/pull/749)
- Added support to read SQL Warnings after ResultSet is read completely [#785](https://github.com/Microsoft/mssql-jdbc/pull/785)

### Fixed Issues
- Fixed Javadoc warnings and removed obselete HTML tags from Javadocs [#786](https://github.com/Microsoft/mssql-jdbc/pull/786)
- Fixed random JUnit failures in framework tests [#762](https://github.com/Microsoft/mssql-jdbc/pull/762)

### Changed
- Improved performance of readLong() function by unrolling loop and using bitwise operators instead of additions [#763](https://github.com/Microsoft/mssql-jdbc/pull/763)
- Removed logging logic which caused performance degradation in AE [#773](https://github.com/Microsoft/mssql-jdbc/pull/773)

## [7.0.0] Stable Release
### Added
- Added 'Automatic-Module-Name' manifest entry to jre10 Jar, allowing JDK 10 users to access driver module 'com.microsoft.sqlserver.jdbc' [#732](https://github.com/Microsoft/mssql-jdbc/pull/732)
- Added setUseBulkCopyForBatchInsert() to request boundary declaration APIs [#739](https://github.com/Microsoft/mssql-jdbc/pull/739)
- Added new test for validation of supported public APIs in request boundary declaration APIs [#746](https://github.com/Microsoft/mssql-jdbc/pull/746)

### Fixed Issues
- Fixed policheck issue with a keyword [#745](https://github.com/Microsoft/mssql-jdbc/pull/745)
- Fixed issues reported by static analysis tools (SonarQube, Fortify) [#747](https://github.com/Microsoft/mssql-jdbc/pull/747)

### Changed
- Reformatted code and updated mssql-jdbc-formatter [#742](https://github.com/Microsoft/mssql-jdbc/pull/742)
- Changed Sha1HashKey to CityHash128Key for generating PreparedStatement handle and metadata cache keys [#717](https://github.com/Microsoft/mssql-jdbc/pull/717)
- Changed order of logic for checking the condition for using Bulk Copy API [#736](https://github.com/Microsoft/mssql-jdbc/pull/736)
- Changed collation name in UTF8SupportTest [#741](https://github.com/Microsoft/mssql-jdbc/pull/741)
- Changed scope of unwanted Public APIs [#757](https://github.com/Microsoft/mssql-jdbc/pull/757)
- Changed behavior of Bulk Copy API for batch inserts to disallow non-parameterized queries [#756](https://github.com/Microsoft/mssql-jdbc/pull/756)
- Changed APIs and JavaDocs for Spatial Datatypes [#752](https://github.com/Microsoft/mssql-jdbc/pull/752)
- Improved Javadoc comments in driver [#754](https://github.com/Microsoft/mssql-jdbc/pull/754), [#760](https://github.com/Microsoft/mssql-jdbc/pull/760)

## [6.5.4] Preview Release
### Added
- Added new connection property "useBulkCopyForBatchInsert" to enable Bulk Copy API support for batch insert operation [#686](https://github.com/Microsoft/mssql-jdbc/pull/686)
- Added implementation for Java 9 introduced Boundary methods APIs on Connection interface [#708](https://github.com/Microsoft/mssql-jdbc/pull/708)
- Added support for "Data Classification Specifications" on fetched resultsets [#709](https://github.com/Microsoft/mssql-jdbc/pull/709)
- Added support for UTF-8 feature extension [#722](https://github.com/Microsoft/mssql-jdbc/pull/722)

### Fixed Issues
- Fixed issue with escaping catalog name when retrieving from database metadata [#718](https://github.com/Microsoft/mssql-jdbc/pull/718)
- Fixed issue with tests requiring additional dependencies [#729](https://github.com/Microsoft/mssql-jdbc/pull/729)

### Changed
- Made driver default compliant to JDBC 4.2 specifications [#711](https://github.com/Microsoft/mssql-jdbc/pull/711)
- Updated ADAL4J dependency version to 1.6.0 [#711](https://github.com/Microsoft/mssql-jdbc/pull/711)
- Cleaned up socket handling implementation to generalize functionality for different JVMs and simplified the logic for single address case [#663](https://github.com/Microsoft/mssql-jdbc/pull/663)

## [6.5.3] Preview Release
### Added
- Added removed constructor back to AKV Provider which supports authentication with a customized method to fetch accessToken [#675](https://github.com/Microsoft/mssql-jdbc/pull/675)
- Added support for JDK 10 for both Maven and Gradle [#691](https://github.com/Microsoft/mssql-jdbc/pull/691)
- Added a resource bundle to handle JUnit error strings [#698](https://github.com/Microsoft/mssql-jdbc/pull/698)

### Fixed Issues
- Fixed the driver disposing user created credentials when using Kerberos Constrained Delegation [#636](https://github.com/Microsoft/mssql-jdbc/pull/636)
- Fixed an issue with HostnameInCertificate when redirected while connected to Azure [#644](https://github.com/Microsoft/mssql-jdbc/pull/644)
- Fixed an intermittent issue with Prepared Statement handle not found [#648](https://github.com/Microsoft/mssql-jdbc/pull/648)
- Fixed a conflict with JDBC Compliance where the driver was returning marked columns as SS_IS_COMPUTED instead of IS_GENERATED [#695](https://github.com/Microsoft/mssql-jdbc/pull/695)
- Fixed maven build warnings and deprecated Java API warnings [#701](https://github.com/Microsoft/mssql-jdbc/pull/701)
- Fixed some Javadoc related warnings [#702](https://github.com/Microsoft/mssql-jdbc/pull/702)

## [6.5.2] Preview Release
### Added
- Added new connection property "cancelQueryTimeout" to cancel QueryTimeout on Connection and Statement [#674](https://github.com/Microsoft/mssql-jdbc/pull/674)

### Fixed Issues
- Improved performance degradation while maintaining JDBC compliance with results from sp_fkeys [#677](https://github.com/Microsoft/mssql-jdbc/pull/677)
- Fixed an issue where ResultSetMetaData instances created by a ResultSet that has been closed were not persisting [#685](https://github.com/Microsoft/mssql-jdbc/pull/685)
- Fixed an issue with PreparedStatement.setBigDecimal when no scale is passed [#684](https://github.com/Microsoft/mssql-jdbc/pull/684)
- Fixed an issue with Clobs/NClobs not persisting after ResultSet/Connection closes [#682](https://github.com/Microsoft/mssql-jdbc/pull/682)

### Changed
- Updated the samples to be usable with Eclipse directly, and updated the driver version used by the samples to 6.4.0.jre9 [#679](https://github.com/Microsoft/mssql-jdbc/pull/679)
- Updated Gradle script for building JDBC Driver [#689](https://github.com/Microsoft/mssql-jdbc/pull/689)
- Updated Maven dependencies for test suite [#676](https://github.com/Microsoft/mssql-jdbc/pull/676)
- Updated multiple Maven dependency and plugin versions [#688](https://github.com/Microsoft/mssql-jdbc/pull/688)

## [6.5.1] Preview Release
### Added
- Test cases for Date, Time, and Datetime2 data types [#558](https://github.com/Microsoft/mssql-jdbc/pull/558)

### Fixed Issues
- Fixed an issue where ResultSetMetadata returned incorrect columnType for Geometry and Geography data types [#657](https://github.com/Microsoft/mssql-jdbc/pull/657)
- Fixed server side CPU Affinity problems caused by uneven connection distribution across NUMA Nodes when multiSubnetFailover is true [#662](https://github.com/Microsoft/mssql-jdbc/pull/662)
- Fixed an issue where Driver wasn't parsing TDS Packets completely to capture exceptions raised inside executed stored procedures [#664](https://github.com/Microsoft/mssql-jdbc/pull/664)
- Fixed an issue where driver throws exception when using setMaxRows() followed by query execution when SHOWPLAN_TEXT is ON [#666](https://github.com/Microsoft/mssql-jdbc/pull/666)

### Changed
- Removed unused imports which forced users to import the ADAL4J library [#652](https://github.com/Microsoft/mssql-jdbc/pull/652)

## [6.5.0] Preview Release
### Added
- Support for spatial datatypes [#642](https://github.com/Microsoft/mssql-jdbc/pull/642)

### Fixed Issues
- Fixed blobs becoming unavailable when the Result Set cursor moves or the Result Set closes [#595](https://github.com/Microsoft/mssql-jdbc/pull/595)
- Fixed an issue when attempting to insert an empty or null value into an encrypted column [#632](https://github.com/Microsoft/mssql-jdbc/pull/632)
- Fixed a misleading error message thrown by the driver when a user doesn't have execute permissions [#635](https://github.com/Microsoft/mssql-jdbc/pull/635)
- Fixed statements throwing SQLServerException instead of java.sql.SQLTimeoutException when the query times out [#641](https://github.com/Microsoft/mssql-jdbc/pull/641)

### Changed
- Unit tests now use SQLException in most cases instead of SQLServerException.

## [6.4.0] Stable Release
### Added
- Support added for AAD Integrated Authentication with ADAL4J on Windows/Linux/Mac OS [#603](https://github.com/Microsoft/mssql-jdbc/pull/603) 
- Enable Recover after MSDTC is restarted [#581](https://github.com/Microsoft/mssql-jdbc/pull/581)
- Added  Version Update configuration rules to project [#541](https://github.com/Microsoft/mssql-jdbc/pull/541)
- JDK 9 Compatibility + JDBC 4.3 API support added to the driver [#601 (https://github.com/Microsoft/mssql-jdbc/pull/601)

### Fixed Issues
- Re-introduced Retry Logic for Prepared Statement Caching implementation and remove detect change context function [#618](https://github.com/Microsoft/mssql-jdbc/pull/618) and [#620](https://github.com/Microsoft/mssql-jdbc/pull/620)
- Fixes for SonarQube Reported issues [#599](https://github.com/Microsoft/mssql-jdbc/pull/599)
- Fixes for Random Assertion Errors [#597](https://github.com/Microsoft/mssql-jdbc/pull/597)

### Changed
- Updated Appveyor to use JDK9 building driver and running tests [#619](https://github.com/Microsoft/mssql-jdbc/pull/619)
- JDK 7 compilation support removed from the driver [#601](https://github.com/Microsoft/mssql-jdbc/pull/601)

## [6.3.6] Preview Release
### Added
- Added support for using database name as part of the key for handle cache [#561](https://github.com/Microsoft/mssql-jdbc/pull/561)
- Updated ADAL4J version to 1.3.0 and also added it into README file [#564](https://github.com/Microsoft/mssql-jdbc/pull/564)

### Fixed Issues 
- Fixed issues with static loggers being set by every constructor invocation  [#563](https://github.com/Microsoft/mssql-jdbc/pull/563)

## [6.3.5] Preview Release
### Added
- Added handle for Account Locked Exception 18486 during login in SQLServerConnection [#522](https://github.com/Microsoft/mssql-jdbc/pull/522)

### Fixed Issues 
- Fixed the issues with Prepared Statement Metadata Caching implementation [#543](https://github.com/Microsoft/mssql-jdbc/pull/543)
- Fixed issues with static logger member in abstract class 'SQLServerClobBase' [#537](https://github.com/Microsoft/mssql-jdbc/pull/537)

## [6.3.4] Preview Release
### Added
- Added new ThreadGroup creation to prevent IllegalThreadStateException if the underlying ThreadGroup has been destroyed [#474](https://github.com/Microsoft/mssql-jdbc/pull/474)
- Added try-with-resources to JUnit tests [#520](https://github.com/Microsoft/mssql-jdbc/pull/520)

### Fixed Issues 
- Fixed the issue with passing parameters names that start with '@' to a CallableStatement [#495](https://github.com/Microsoft/mssql-jdbc/pull/495)
- Fixed SQLServerDataTable creation being O(n^2) issue [#514](https://github.com/Microsoft/mssql-jdbc/pull/514)

### Changed
- Changed some manual array copying to System.arraycopy() [#500](https://github.com/Microsoft/mssql-jdbc/pull/500)
- Removed redundant toString() on String objects [#501](https://github.com/Microsoft/mssql-jdbc/pull/501)
- Replaced literals with constants [#502](https://github.com/Microsoft/mssql-jdbc/pull/502)

## [6.3.3] Preview Release
### Added
- Added connection properties for specifying custom TrustManager [#74](https://github.com/Microsoft/mssql-jdbc/pull/74)

### Fixed Issues 
- Fixed exception thrown by getters on null columns  [#488](https://github.com/Microsoft/mssql-jdbc/pull/488)
- Fixed issue with DatabaseMetaData#getImportedKeys() returns wrong value for DELETE_RULE [#490](https://github.com/Microsoft/mssql-jdbc/pull/490)
- Fixed issue with ActivityCorrelator causing a classloader leak [#465](https://github.com/Microsoft/mssql-jdbc/pull/465)

### Changed
- Removed explicit extends Object [#469](https://github.com/Microsoft/mssql-jdbc/pull/469)
- Removed unnecessary return statements [#471](https://github.com/Microsoft/mssql-jdbc/pull/471)
- Simplified overly complex boolean expressions [#472](https://github.com/Microsoft/mssql-jdbc/pull/472)
- Replaced explicit types with <> (the diamond operator) [#420](https://github.com/Microsoft/mssql-jdbc/pull/420)

## [6.3.2] Preview Release
### Added
- Added new connection property: sslProtocol [#422](https://github.com/Microsoft/mssql-jdbc/pull/422)
- Added "slow" tag to long-running tests [#461](https://github.com/Microsoft/mssql-jdbc/pull/461)

### Fixed Issues 
- Fixed some error messages [#452](https://github.com/Microsoft/mssql-jdbc/pull/452) & [#459](https://github.com/Microsoft/mssql-jdbc/pull/459)
- Fixed statement leaks [#455](https://github.com/Microsoft/mssql-jdbc/pull/455)
- Fixed an issue regarding loginTimeout with TLS [#456](https://github.com/Microsoft/mssql-jdbc/pull/456)
- Fixed sql_variant issue with String type [#442](https://github.com/Microsoft/mssql-jdbc/pull/442)
- Fixed issue with throwing error message for unsupported datatype [#450](https://github.com/Microsoft/mssql-jdbc/pull/450)
- Fixed issue that initial batchException was not thrown [#458](https://github.com/Microsoft/mssql-jdbc/pull/458)

### Changed
- Changed sendStringParameterAsUnicode to impact set/update null [#445](https://github.com/Microsoft/mssql-jdbc/pull/445)
- Removed connection property: fipsProvider [#460](https://github.com/Microsoft/mssql-jdbc/pull/460)
- Replaced for and while loops with foeach loops [#421](https://github.com/Microsoft/mssql-jdbc/pull/421)
- Replaced explicit types with the diamond operator [#468](https://github.com/Microsoft/mssql-jdbc/pull/468) & [#420](https://github.com/Microsoft/mssql-jdbc/pull/420)

## [6.3.1] Preview Release
### Added
- Added support for datetime/smallDatetime in TVP [#435](https://github.com/Microsoft/mssql-jdbc/pull/435)
- Added more JUnit tests for Always Encrypted [#432](https://github.com/Microsoft/mssql-jdbc/pull/432)

### Fixed Issues 
- Fixed getString issue for uniqueIdentifier [#423](https://github.com/Microsoft/mssql-jdbc/pull/423)

### Changed
- Skip long running tests based on Tag [#425](https://github.com/Microsoft/mssql-jdbc/pull/425)
- Removed volatile keyword [#409](https://github.com/Microsoft/mssql-jdbc/pull/409)

## [6.3.0] Preview Release
### Added
- Added support for sql_variant datatype [#387](https://github.com/Microsoft/mssql-jdbc/pull/387)
- Added more JUnit tests for Always Encrypted [#404](https://github.com/Microsoft/mssql-jdbc/pull/404)

### Fixed Issues 
- Fixed Turkey locale issue when lowercasing an "i" [#384](https://github.com/Microsoft/mssql-jdbc/pull/384)
- Fixed issue with incorrect parameter count for INSERT with subquery [#373](https://github.com/Microsoft/mssql-jdbc/pull/373)
- Fixed issue with running DDL in PreparedStatement [#372](https://github.com/Microsoft/mssql-jdbc/pull/372)
- Fixed issue with parameter metadata with whitespace characters [#371](https://github.com/Microsoft/mssql-jdbc/pull/371)
- Fixed handling of explicit boxing and unboxing [#84](https://github.com/Microsoft/mssql-jdbc/pull/84)
- Fixed metadata caching batch query issue [#393](https://github.com/Microsoft/mssql-jdbc/pull/393)
- Fixed javadoc issue for the newest maven version [#385](https://github.com/Microsoft/mssql-jdbc/pull/385)

### Changed
- Updated ADAL4J dependency to version 1.2.0 [#392](https://github.com/Microsoft/mssql-jdbc/pull/392)
- Updated azure-keyvault dependency to version 1.0.0 [#397](https://github.com/Microsoft/mssql-jdbc/pull/397)

## [6.2.2] Hotfix & Stable Release
### Changed
- Updated ADAL4J to version 1.2.0 and AKV to version 1.0.0 [#516](https://github.com/Microsoft/mssql-jdbc/pull/516)

## [6.2.1] Hotfix & Stable Release
### Fixed Issues 
- Fixed queries without parameters using preparedStatement [#372](https://github.com/Microsoft/mssql-jdbc/pull/372)
### Changed
- Removed metadata caching [#377](https://github.com/Microsoft/mssql-jdbc/pull/377)

## [6.2.0] Release Candidate
### Added
- Added TVP and BulkCopy random data test for all data types with server cursor [#319](https://github.com/Microsoft/mssql-jdbc/pull/319)
- Added AE setup and test [#337](https://github.com/Microsoft/mssql-jdbc/pull/337),[328](https://github.com/Microsoft/mssql-jdbc/pull/328)
- Added validation for javadocs for every commit [#338](https://github.com/Microsoft/mssql-jdbc/pull/338)
- Added metdata caching [#345](https://github.com/Microsoft/mssql-jdbc/pull/345)
- Added caching mvn dependencies for Appveyor [#320](https://github.com/Microsoft/mssql-jdbc/pull/320)
- Added caching mvn dependencies for Travis-CI [#322](https://github.com/Microsoft/mssql-jdbc/pull/322)
- Added handle for bulkcopy exceptions [#286](https://github.com/Microsoft/mssql-jdbc/pull/286)
- Added handle for TVP exceptions [#285](https://github.com/Microsoft/mssql-jdbc/pull/285)

### Fixed Issues 
- Fixed metadata caching issue with AE on connection [#361](https://github.com/Microsoft/mssql-jdbc/pull/361)
- Fixed issue with String index out of range parameter metadata [#353](https://github.com/Microsoft/mssql-jdbc/pull/353)
- Fixed javaDocs [#354](https://github.com/Microsoft/mssql-jdbc/pull/354) 
- Fixed javaDocs [#299](https://github.com/Microsoft/mssql-jdbc/pull/299)
- Performance fix from @brettwooldridge [#347](https://github.com/Microsoft/mssql-jdbc/pull/347)
- Get local host name before opening TDSChannel [#324](https://github.com/Microsoft/mssql-jdbc/pull/324)
- Fixed TVP Time issue [#317](https://github.com/Microsoft/mssql-jdbc/pull/317)
- Fixed SonarQube issues [#300](https://github.com/Microsoft/mssql-jdbc/pull/300)
- Fixed SonarQube issues [#301](https://github.com/Microsoft/mssql-jdbc/pull/301)
- Fixed random TDS invalid error [#310](https://github.com/Microsoft/mssql-jdbc/pull/310)
- Fixed password logging [#298](https://github.com/Microsoft/mssql-jdbc/pull/298)
- Fixed bulkcopy cursor issue [#270](https://github.com/Microsoft/mssql-jdbc/pull/270)

### Changed
- Refresh Kerberos configuration [#279](https://github.com/Microsoft/mssql-jdbc/pull/279)

## [6.1.7] Preview Release
### Added
- Added support for data type LONGVARCHAR, LONGNVARCHAR, LONGVARBINARY and SQLXML in TVP [#259](https://github.com/Microsoft/mssql-jdbc/pull/259)
- Added new connection property to accept custom JAAS configuration for Kerberos [#254](https://github.com/Microsoft/mssql-jdbc/pull/254)
- Added support for server cursor with TVP [#234](https://github.com/Microsoft/mssql-jdbc/pull/234) 
- Experimental Feature: Added new connection property to support network timeout [#253](https://github.com/Microsoft/mssql-jdbc/pull/253)
- Added support to authenticate Kerberos with principal and password [#163](https://github.com/Microsoft/mssql-jdbc/pull/163)
- Added temporal types to BulkCopyCSVTestInput.csv [#262](https://github.com/Microsoft/mssql-jdbc/pull/262)
- Added automatic detection of REALM in SPN needed for Cross Domain authentication [#40](https://github.com/Microsoft/mssql-jdbc/pull/40)

### Changed
- Updated minor semantics [#232](https://github.com/Microsoft/mssql-jdbc/pull/232)
- Cleaned up Azure Active Directory (AAD) Authentication methods [#256](https://github.com/Microsoft/mssql-jdbc/pull/256)
- Updated permission check before setting network timeout [#255](https://github.com/Microsoft/mssql-jdbc/pull/255)

### Fixed Issues
- Turn TNIR (TransparentNetworkIPResolution) off for Azure Active Directory (AAD) Authentication and changed TNIR multipliers [#240](https://github.com/Microsoft/mssql-jdbc/pull/240)
- Wrapped ClassCastException in BulkCopy with SQLServerException [#260](https://github.com/Microsoft/mssql-jdbc/pull/260)
- Initialized the XA transaction manager for each XAResource [#257](https://github.com/Microsoft/mssql-jdbc/pull/257)
- Fixed BigDecimal scale rounding issue in BulkCopy [#230](https://github.com/Microsoft/mssql-jdbc/issues/230)
- Fixed the invalid exception thrown when stored procedure does not exist is used with TVP [#265](https://github.com/Microsoft/mssql-jdbc/pull/265)

## [6.1.6] Preview Release
### Added
- Added constrained delegation to connection sample [#188](https://github.com/Microsoft/mssql-jdbc/pull/188)
- Added snapshot to identify nightly/dev builds [#221](https://github.com/Microsoft/mssql-jdbc/pull/221)
- Clarifying public deprecated constructors in LOBs [#226](https://github.com/Microsoft/mssql-jdbc/pull/226)
- Added OSGI Headers in MANIFEST.MF [#218](https://github.com/Microsoft/mssql-jdbc/pull/218)
- Added cause to SQLServerException [#202](https://github.com/Microsoft/mssql-jdbc/pull/202)

### Changed
- Removed java.io.Serializable interface from SQLServerConnectionPoolProxy [#201](https://github.com/Microsoft/mssql-jdbc/pull/201)
- Refactored DROP TABLE and DROP PROCEDURE calls in test code [#222](https://github.com/Microsoft/mssql-jdbc/pull/222/files)
- Removed obsolete methods from DriverJDBCVersion [#187](https://github.com/Microsoft/mssql-jdbc/pull/187)

### Fixed Issues
- Typos in SQLServerConnectionPoolProxy [#189](https://github.com/Microsoft/mssql-jdbc/pull/189)
- Fixed issue where exceptions are thrown if comments are in a SQL string [#157](https://github.com/Microsoft/mssql-jdbc/issues/157)
- Fixed test failures on pre-2016 servers [#215](https://github.com/Microsoft/mssql-jdbc/pull/215)
- Fixed SQLServerExceptions that are wrapped by another SQLServerException [#213](https://github.com/Microsoft/mssql-jdbc/pull/213)
- Fixed a stream isClosed error on LOBs test [#233](https://github.com/Microsoft/mssql-jdbc/pull/223)
- LOBs are fully materialised [#16](https://github.com/Microsoft/mssql-jdbc/issues/16)
- Fix precision issue in TVP [#217](https://github.com/Microsoft/mssql-jdbc/pull/217)
- Re-interrupt the current thread in order to restore the threads interrupt status [#196](https://github.com/Microsoft/mssql-jdbc/issues/196)
- Re-use parameter metadata when using Always Encrypted [#195](https://github.com/Microsoft/mssql-jdbc/issues/195)
- Improved performance for PreparedStatements through minimized server round-trips [#166](https://github.com/Microsoft/mssql-jdbc/issues/166)

## [6.1.5] Preview Release
### Added
- Added socket timeout exception as cause[#180](https://github.com/Microsoft/mssql-jdbc/pull/180)
- Added Constrained delegation support[#178](https://github.com/Microsoft/mssql-jdbc/pull/178)
- Added JUnit test for Statement test[#174](https://github.com/Microsoft/mssql-jdbc/pull/174)
- Added test for statement.cancel() when MultiSubnetFailover is set to true[#173](https://github.com/Microsoft/mssql-jdbc/pull/173)
- Added tests for lobs [#168](https://github.com/Microsoft/mssql-jdbc/pull/168)
- Added badges for License, Maven Central, JavaDocs & gitter chat room [#184](https://github.com/Microsoft/mssql-jdbc/pull/184)

### Changed
- Enabled update counts for SELECT INTO statements[#175](https://github.com/Microsoft/mssql-jdbc/pull/175)
- Use Executor service instead of thread[#162](https://github.com/Microsoft/mssql-jdbc/pull/162)
- Convert socket adaptor to socket[#160](https://github.com/Microsoft/mssql-jdbc/pull/160)

### Fixed Issues
- Fixed local test failures [#179](https://github.com/Microsoft/mssql-jdbc/pull/179) 
- Fixed random failure in BulkCopyColumnMapping test[#165](https://github.com/Microsoft/mssql-jdbc/pull/165)

## [6.1.4] Preview Release
### Added
- Added isWrapperFor methods for MetaData classes[#94](https://github.com/Microsoft/mssql-jdbc/pull/94)
- Added Code Coverage [#136](https://github.com/Microsoft/mssql-jdbc/pull/136)
- Added TVP schema test [#137](https://github.com/Microsoft/mssql-jdbc/pull/137)
- Introduced FIPS boolean property [#135](https://github.com/Microsoft/mssql-jdbc/pull/135)
- Added unit statement test cases [#147](https://github.com/Microsoft/mssql-jdbc/pull/147)

### Changed
- Enabled AAD Authentication with Access Token on Linux [#142](https://github.com/Microsoft/mssql-jdbc/pull/142)
- Enabled AAD Authentication with ActiveDirectoryPassword on Linux [#146](https://github.com/Microsoft/mssql-jdbc/pull/146)
- Made Azure Key Vault and Azure Active Directory Authentication Dependencies optional [#148](https://github.com/Microsoft/mssql-jdbc/pull/148)
- Getting TVP name from ParameterMetaData when using TVP with a stored procedure [#138](https://github.com/Microsoft/mssql-jdbc/pull/138)

### Fixed Issues
- Fixed getBinaryStream issue [#133](https://github.com/Microsoft/mssql-jdbc/pull/133) 
- Fixed an issue of Bulk Copy when AlwaysEncrypted is enabled on connection and destination table is not encrypted [#151](https://github.com/Microsoft/mssql-jdbc/pull/151)


## [6.1.3] Preview Release
### Added
 - Added Binary and Varbinary types to the jUnit test framework [#119](https://github.com/Microsoft/mssql-jdbc/pull/119)
 - Added BulkCopy test cases for csv [#123](https://github.com/Microsoft/mssql-jdbc/pull/123)
 - Added BulkCopy ColumnMapping test cases [#127](https://github.com/Microsoft/mssql-jdbc/pull/127)

### Changed
 - Switched to clean rounding for bigDecimal [#118](https://github.com/Microsoft/mssql-jdbc/pull/118)
 - Updated BVT tests to use jUnit test framework [#120](https://github.com/Microsoft/mssql-jdbc/pull/120)
 - In case of socket timeout occurrence, avoid connection retry [#122](https://github.com/Microsoft/mssql-jdbc/pull/122)
 - Changed ant build file to skip tests [#126](https://github.com/Microsoft/mssql-jdbc/pull/126)

### Fixed Issues
 - Fixed the inconsistent coding style [#4](https://github.com/Microsoft/mssql-jdbc/issues/4) 
 - Fixed NullPointerException in case when SocketTimeout occurs [#65](https://github.com/Microsoft/mssql-jdbc/issues/121) 

 
## [6.1.2] Preview Release
### Added
 - Socket timeout implementation for both connection string and data source [#85](https://github.com/Microsoft/mssql-jdbc/pull/85)
 - Query timeout API for datasource [#88](https://github.com/Microsoft/mssql-jdbc/pull/88)
 - Added connection tests [#95](https://github.com/Microsoft/mssql-jdbc/pull/95)
 - Added Support for FIPS enabled JVM [#97](https://github.com/Microsoft/mssql-jdbc/pull/97)
 - Added additional tests for bulk copy [#110] (https://github.com/Microsoft/mssql-jdbc/pull/110)

### Changed
 - Remove redundant type casts [#63](https://github.com/Microsoft/mssql-jdbc/pull/63) 
 - Read SQL Server error message if status flag has DONE_ERROR set [#73](https://github.com/Microsoft/mssql-jdbc/pull/73)
 - Fix a bug when the value of queryTimeout is bigger than the max value of integer [#78](https://github.com/Microsoft/mssql-jdbc/pull/78) 
 - Add new dependencies to gradle build script [#81](https://github.com/Microsoft/mssql-jdbc/pull/81)
 - Updates to test framework [#90](https://github.com/Microsoft/mssql-jdbc/pull/90)

### Fixed Issues
 - Set the jre8 version as default [#59](https://github.com/Microsoft/mssql-jdbc/issues/59) 
 - Fixed exception SQL Server instance in use does not support column encryption [#65](https://github.com/Microsoft/mssql-jdbc/issues/65) 
 - TVP Handling is causing exception when calling SP with return value [#80](https://github.com/Microsoft/mssql-jdbc/issues/80) 
 - BigDecimal in TVP can incorrectly cause SQLServerException related to invalid precision or scale [#86](https://github.com/Microsoft/mssql-jdbc/issues/86) 
 - Fixed the connection close issue on using variant type [#91] (https://github.com/Microsoft/mssql-jdbc/issues/91)


## [6.1.1] Preview Release
### Added
- Java Docs [#46](https://github.com/Microsoft/mssql-jdbc/pull/46)
- Driver version number in LOGIN7 packet [#43](https://github.com/Microsoft/mssql-jdbc/pull/43)
- Travis- CI Integration [#23](https://github.com/Microsoft/mssql-jdbc/pull/23)
- Appveyor Integration [#23](https://github.com/Microsoft/mssql-jdbc/pull/23)
- Make Ms Jdbc driver more Spring friendly [#9](https://github.com/Microsoft/mssql-jdbc/pull/9)
- Implement Driver#getParentLogger [#8](https://github.com/Microsoft/mssql-jdbc/pull/8)
- Implement missing MetaData #unwrap methods [#12](https://github.com/Microsoft/mssql-jdbc/pull/12)
- Added Gradle build script [#54](https://github.com/Microsoft/mssql-jdbc/pull/54)
- Added a queryTimeout connection parameter [#45](https://github.com/Microsoft/mssql-jdbc/pull/45)
- Added Stored Procedure support for TVP [#47](https://github.com/Microsoft/mssql-jdbc/pull/47)

### Changed
- Use StandardCharsets [#15](https://github.com/Microsoft/mssql-jdbc/pull/15)
- Use Charset throughout [#26](https://github.com/Microsoft/mssql-jdbc/pull/26)
- Upgrade azure-keyvault to 0.9.7 [#50](https://github.com/Microsoft/mssql-jdbc/pull/50)  
- Avoid unnecessary calls to String copy constructor [#14](https://github.com/Microsoft/mssql-jdbc/pull/14)
- make setObject() throw a clear exception for TVP when using with result set [#48](https://github.com/Microsoft/mssql-jdbc/pull/48)
- Few clean-ups like remove wild card imports, unused imports etc.  [#52](https://github.com/Microsoft/mssql-jdbc/pull/52)
- Update Maven Plugin [#55](https://github.com/Microsoft/mssql-jdbc/pull/55)
 

## [6.1.0] Stable Release
### Changed
- Open Sourced.
