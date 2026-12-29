/*
 * Microsoft JDBC Driver for SQL Server Copyright(c) Microsoft Corporation All rights reserved. This program is made
 * available under the terms of the MIT License. See the LICENSE file in the project root for more information.
 */

package com.microsoft.sqlserver.jdbc;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.Signature;
import java.security.SignatureException;
import java.security.cert.CertificateException;
import java.security.cert.CertificateExpiredException;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.security.spec.MGF1ParameterSpec;
import java.security.spec.PSSParameterSpec;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.text.MessageFormat;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.concurrent.ConcurrentHashMap;


/**
 * 
 * Provides the implementation of the VSM Enclave Provider. The enclave provider encapsulates the client-side
 * implementation details of the enclave attestation protocol.
 *
 */
public class SQLServerVSMEnclaveProvider implements ISQLServerEnclaveProvider {

    private static EnclaveSessionCache enclaveCache = new EnclaveSessionCache();

    private VSMAttestationParameters vsmParams = null;
    private VSMAttestationResponse hgsResponse = null;
    private String attestationUrl = null;
    private EnclaveSession enclaveSession = null;

    /**
     * default constructor
     */
    public SQLServerVSMEnclaveProvider() {
        // default constructor
    }

    @Override
    public void getAttestationParameters(String url) throws SQLServerException {
        if (null == vsmParams) {
            attestationUrl = url;
            vsmParams = new VSMAttestationParameters();
        }
    }

    @Override
    public ArrayList<byte[]> createEnclaveSession(SQLServerConnection connection, SQLServerStatement statement,
            String userSql, String preparedTypeDefinitions, Parameter[] params,
            ArrayList<String> parameterNames) throws SQLServerException {
        // A pending response belongs to this attempt; retries may have cached parameter metadata.
        hgsResponse = null;
        try {
            // Check if the session exists in our cache
            StringBuilder keyLookup = new StringBuilder(connection.getServerName()).append(connection.getCatalog())
                    .append(attestationUrl);
            EnclaveCacheEntry entry = enclaveCache.getSession(keyLookup.toString());
            if (null != entry) {
                this.enclaveSession = entry.getEnclaveSession();
                this.vsmParams = (VSMAttestationParameters) entry.getBaseAttestationRequest();
            }
            ArrayList<byte[]> b = describeParameterEncryption(connection, statement, userSql, preparedTypeDefinitions,
                    params, parameterNames);
            if (connection.enclaveEstablished()) {
                return b;
            } else if (null != hgsResponse && !connection.enclaveEstablished()) {
                try {
                    enclaveSession = new EnclaveSession(hgsResponse.getSessionID(),
                            vsmParams.createSessionSecret(hgsResponse.getDHpublicKey()));
                    enclaveCache.addEntry(connection.getServerName(), connection.getCatalog(),
                            connection.enclaveAttestationUrl, vsmParams, enclaveSession);
                } catch (GeneralSecurityException e) {
                    SQLServerException.makeFromDriverError(connection, this, e.getLocalizedMessage(), "0", false, e);
                }
            }
            return b;
        } finally {
            // Do not retain a response across failures or session-key derivation attempts.
            hgsResponse = null;
        }
    }

    @Override
    public void invalidateEnclaveSession() {
        if (null != enclaveSession) {
            enclaveCache.removeEntry(enclaveSession);
        }
        enclaveSession = null;
        vsmParams = null;
        attestationUrl = null;
    }

    @Override
    public EnclaveSession getEnclaveSession() {
        return enclaveSession;
    }

    private void validateAttestationResponse(VSMAttestationResponse response) throws SQLServerException {
        try {
            byte[] attestationCerts = getAttestationCertificates();
            response.validateCert(attestationCerts);
            response.validateStatementSignature();
            response.validateDHPublicKey();
        } catch (IOException | GeneralSecurityException e) {
            SQLServerException.makeFromDriverError(null, this, e.getLocalizedMessage(), "0", false, e);
        }
    }

    private static ConcurrentHashMap<String, X509CertificateEntry> certificateCache = new ConcurrentHashMap<>();

    private byte[] getAttestationCertificates() throws IOException {
        byte[] certData = null;
        X509CertificateEntry cacheEntry = certificateCache.get(attestationUrl);
        if (null != cacheEntry && !cacheEntry.expired()) {
            certData = cacheEntry.getCertificates();
        } else if (null != cacheEntry && cacheEntry.expired()) {
            certificateCache.remove(attestationUrl);
        }

        if (null == certData) {
            java.net.URL url = new java.net.URL(attestationUrl + "/attestationservice.svc/v2.0/signingCertificates/");
            java.net.URLConnection con = url.openConnection();
            byte[] buff = new byte[con.getInputStream().available()];
            con.getInputStream().read(buff, 0, buff.length);
            String s = new String(buff);
            // omit the square brackets that come with the JSON
            String[] bytesString = s.substring(1, s.length() - 1).split(",");
            certData = new byte[bytesString.length];
            for (int i = 0; i < certData.length; i++) {
                certData[i] = (byte) (Integer.parseInt(bytesString[i]));
            }
            certificateCache.put(attestationUrl, new X509CertificateEntry(certData));
        }
        return certData;
    }

    private ArrayList<byte[]> describeParameterEncryption(SQLServerConnection connection, SQLServerStatement statement,
            String userSql, String preparedTypeDefinitions, Parameter[] params,
            ArrayList<String> parameterNames) throws SQLServerException {

        // sp_describe_parameter_encryption stored procedure with 2 params
        final String SDPE1 = "EXEC sp_describe_parameter_encryption ?,?";

        // sp_describe_parameter_encryption stored procedure with 3 params
        final String SDPE2 = "EXEC sp_describe_parameter_encryption ?,?,?";

        ArrayList<byte[]> enclaveRequestedCEKs = new ArrayList<>();
        try (PreparedStatement stmt = connection.prepareStatement(connection.enclaveEstablished() ? SDPE1 : SDPE2)) {
            // Until an enclave session is established, cached metadata must not skip fresh attestation on a retry.
            if (!connection.enclaveEstablished()
                    || connection.getServerColumnEncryptionVersion() == ColumnEncryptionVersion.AE_V2 || params == null
                    || params.length == 0 || !ParameterMetaDataCache.getQueryMetadata(params, parameterNames,
                            connection, statement, userSql)) {
                try (ResultSet rs = connection.enclaveEstablished() ? executeSDPEv1(stmt, userSql,
                        preparedTypeDefinitions) : executeSDPEv2(stmt, userSql, preparedTypeDefinitions, vsmParams)) {
                    if (null == rs) {
                        // No results. Meaning no parameter.
                        // Should never happen.
                        return enclaveRequestedCEKs;
                    }
                    processSDPEv1(userSql, preparedTypeDefinitions, params, parameterNames, connection, statement, stmt,
                            rs, enclaveRequestedCEKs);
                    // Process the third resultset.
                    if (connection.isAEv2() && stmt.getMoreResults()) {
                        try (ResultSet hgsRs = (SQLServerResultSet) stmt.getResultSet()) {
                            if (hgsRs.next()) {
                                VSMAttestationResponse response = new VSMAttestationResponse(hgsRs.getBytes(1));
                                // Retain a session candidate only after all certificate, report, and DH checks pass.
                                validateAttestationResponse(response);
                                hgsResponse = response;
                            } else {
                                SQLServerException.makeFromDriverError(null, this,
                                        SQLServerException.getErrString("R_UnableRetrieveParameterMetadata"), "0",
                                        false);
                            }
                        }
                    }
                }
            }
        } catch (SQLException | IOException e) {
            if (e instanceof SQLServerException) {
                throw (SQLServerException) e;
            } else {
                throw new SQLServerException(SQLServerException.getErrString("R_UnableRetrieveParameterMetadata"), null,
                        0, e);
            }
        }
        return enclaveRequestedCEKs;
    }
}


class VSMAttestationParameters extends BaseAttestationRequest {
    // Type 3 is VSM, sent as Little Endian 0x30000000
    private static final byte[] ENCLAVE_TYPE = new byte[] {0x3, 0x0, 0x0, 0x0};

    VSMAttestationParameters() throws SQLServerException {
        enclaveChallenge = new byte[] {0x0, 0x0, 0x0, 0x0};
        initBcryptECDH();
    }

    @Override
    byte[] getBytes() throws IOException {
        ByteArrayOutputStream os = new ByteArrayOutputStream();
        os.write(ENCLAVE_TYPE);
        os.write(enclaveChallenge);
        os.write(ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt(ENCLAVE_LENGTH).array());
        os.write(ECDH_MAGIC);
        os.write(x);
        os.write(y);
        return os.toByteArray();
    }
}


@SuppressWarnings("unused")
class VSMAttestationResponse extends BaseAttestationResponse {
    private byte[] healthReportCertificate;
    private byte[] enclaveReportPackage;
    private X509Certificate healthCert;

    VSMAttestationResponse(byte[] b) throws SQLServerException {
        /*-
         * Parse the attestation response.
         * 
         * Total Size of the response - 4B
         * Size of the Identity - 4B 
         * Size of the HealthCert - 4B
         * Size of the EnclaveReport - 4B
         * Enclave PK - identitySize bytes
         * Health Certificate - healthReportSize bytes
         * Enclave Report Package - enclaveReportSize bytes
         * Session Info Size - 4B
         * Session ID - 8B
         * DH Public Key Size - 4B
         * DH Public Key Signature Size - 4B
         * DH Public Key - dhpkSize bytes
         * DH Public Key Signature - dhpkSsize bytes
         */
        if (null == b || b.length < 4 * Integer.BYTES) {
            throwInvalidResponseLength();
        }
        ByteBuffer response = ByteBuffer.wrap(b).order(ByteOrder.LITTLE_ENDIAN);
        this.totalSize = response.getInt();
        this.identitySize = response.getInt();
        int healthReportSize = response.getInt();
        int enclaveReportSize = response.getInt();

        // The declared total size can exclude session info. Use the buffer length to bound reads and allocations.
        int sessionHeaderSize = 3 * Integer.BYTES + sessionID.length;
        long responseFieldsSize = (long) identitySize + healthReportSize + enclaveReportSize;
        if (identitySize < 0 || healthReportSize < 0 || enclaveReportSize < 0
                || responseFieldsSize + sessionHeaderSize > response.remaining()) {
            throwInvalidResponseLength();
        }

        enclavePK = new byte[identitySize];
        healthReportCertificate = new byte[healthReportSize];
        enclaveReportPackage = new byte[enclaveReportSize];
        response.get(enclavePK);
        response.get(healthReportCertificate);
        response.get(enclaveReportPackage);

        // Session info size counts the bytes that follow it: session ID, DH sizes, DH key and DH signature.
        this.sessionInfoSize = response.getInt();
        if (sessionInfoSize != response.remaining()) {
            throwInvalidResponseLength();
        }
        response.get(sessionID);
        this.dhpkSize = response.getInt();
        this.dhpkSsize = response.getInt();
        if (dhpkSize < 0 || dhpkSsize < 0 || (long) dhpkSize + dhpkSsize != response.remaining()) {
            throwInvalidResponseLength();
        }

        dhPublicKey = new byte[dhpkSize];
        publicKeySig = new byte[dhpkSsize];
        response.get(dhPublicKey);
        response.get(publicKeySig);

        // Create a X.509 certificate from the bytes
        try {
            CertificateFactory cf = CertificateFactory.getInstance("X.509");
            healthCert = (X509Certificate) cf.generateCertificate(new ByteArrayInputStream(healthReportCertificate));
        } catch (CertificateException ce) {
            MessageFormat form = new MessageFormat(SQLServerException.getErrString("R_HealthCertError"));
            Object[] msgArgs = {ce.getLocalizedMessage()};
            SQLServerException.makeFromDriverError(null, null, form.format(msgArgs), null, true, ce);
        }
    }

    private void throwInvalidResponseLength() throws SQLServerException {
        SQLServerException.makeFromDriverError(null, this, SQLServerResource.getResource("R_EnclaveResponseLengthError"),
                "0", false);
    }

    @SuppressWarnings("unchecked")
    void validateCert(byte[] b) throws SQLServerException {
        if (null != b) {
            try {
                CertificateFactory cf = CertificateFactory.getInstance("X.509");
                Collection<X509Certificate> certs = (Collection<X509Certificate>) cf
                        .generateCertificates(new ByteArrayInputStream(b));
                for (X509Certificate cert : certs) {
                    try {
                        cert.checkValidity();
                        healthCert.verify(cert.getPublicKey());
                        return;
                    } catch (SignatureException | CertificateExpiredException e) {
                        // Doesn't match, but continue looping through the rest of the certificates
                    }
                }
            } catch (GeneralSecurityException e) {
                SQLServerException.makeFromDriverError(null, this, e.getLocalizedMessage(), "0", false, e);
            }
        }
        SQLServerException.makeFromDriverError(null, this, SQLServerResource.getResource("R_InvalidHealthCert"), "0",
                false);
    }

    void validateStatementSignature() throws SQLServerException, GeneralSecurityException {
        /*-
         * Parse the Enclave Report Package fields.
         * 
         * Package Size - 4B
         * Version - 4B
         * Signature Scheme - 4B
         * Signed Statement Bytes Size - 4B 
         * Signature Size - 4B
         * Reserved - 4B
         * Signed Statement - signedStatementSize bytes contains:
         *      Report Size - 4B
         *      Report Version - 4B
         *      Enclave Data - 64B
         *      Enclave Identity - 152B
         *      ??? - 720B
         * Signature Blob - signatureSize bytes
         */
        if (null == enclaveReportPackage || enclaveReportPackage.length < 24) {
            SQLServerException.makeFromDriverError(null, this,
                    SQLServerResource.getResource("R_EnclavePackageLengthError"), "0", false);
        }

        ByteBuffer enclaveReportPackageBuffer = ByteBuffer.wrap(enclaveReportPackage).order(ByteOrder.LITTLE_ENDIAN);
        int packageSize = enclaveReportPackageBuffer.getInt();
        enclaveReportPackageBuffer.getInt(); // version
        enclaveReportPackageBuffer.getInt(); // signatureScheme
        int signedStatementSize = enclaveReportPackageBuffer.getInt();
        int signatureSize = enclaveReportPackageBuffer.getInt();
        enclaveReportPackageBuffer.getInt(); // reserved

        long expectedPackageSize = 24L + signedStatementSize + signatureSize;
        if (signedStatementSize < ENCLAVE_IDENTITY_OFFSET + ENCLAVE_IDENTITY_SIZE || signatureSize < 0
                || packageSize != expectedPackageSize || packageSize != enclaveReportPackage.length) {
            SQLServerException.makeFromDriverError(null, this,
                    SQLServerResource.getResource("R_EnclavePackageLengthError"), "0", false);
        }

        byte[] signedStatement = new byte[signedStatementSize];
        enclaveReportPackageBuffer.get(signedStatement, 0, signedStatementSize);
        byte[] signatureBlob = new byte[signatureSize];
        enclaveReportPackageBuffer.get(signatureBlob, 0, signatureSize);

        if (enclaveReportPackageBuffer.remaining() != 0) {
            SQLServerException.makeFromDriverError(null, this,
                    SQLServerResource.getResource("R_EnclavePackageLengthError"), "0", false);
        }

        Signature sig = null;
        try {
            sig = Signature.getInstance("RSASSA-PSS"); // CodeQL [SM05136] Required for an external standard: Always Encrypted with VBS secure enclaves attestation reports are signed with RSASSA-PSS using SHA-256/MGF1-SHA256 per the Windows VBS health attestation format (https://learn.microsoft.com/sql/relational-databases/security/encryption/always-encrypted-enclaves)
        } catch (NoSuchAlgorithmException e) {
            /*
             * RSASSA-PSS was added in JDK 11, the user might be using an older version of Java. Use BC as backup.
             * Remove this logic if JDK 8 stops being supported or backports RSASSA-PSS
             */
            SQLServerBouncyCastleLoader.loadBouncyCastle();
            sig = Signature.getInstance("RSASSA-PSS"); // CodeQL [SM05136] Required for an external standard: Always Encrypted with VBS secure enclaves attestation reports are signed with RSASSA-PSS using SHA-256/MGF1-SHA256 per the Windows VBS health attestation format (https://learn.microsoft.com/sql/relational-databases/security/encryption/always-encrypted-enclaves)
        }
        PSSParameterSpec pss = new PSSParameterSpec("SHA-256", "MGF1", MGF1ParameterSpec.SHA256, 32, 1);
        sig.setParameter(pss);
        sig.initVerify(healthCert);
        sig.update(signedStatement);
        if (!sig.verify(signatureBlob)) {
            SQLServerException.makeFromDriverError(null, this,
                    SQLServerResource.getResource("R_InvalidSignedStatement"), "0", false);
        }

        // The signed report must declare all identity bytes as part of the report, not only in trailing signed data.
        // The signature is already valid here, so an invalid size is a length error rather than a signature error.
        long reportSize = ByteBuffer.wrap(signedStatement).order(ByteOrder.LITTLE_ENDIAN).getInt() & 0xFFFFFFFFL;
        if (reportSize < ENCLAVE_IDENTITY_OFFSET + ENCLAVE_IDENTITY_SIZE || reportSize > signedStatement.length) {
            SQLServerException.makeFromDriverError(null, this,
                    SQLServerResource.getResource("R_EnclavePackageLengthError"), "0", false);
        }

        // Signature is verified; now confirm the enclave public key is the one committed to by the signed report.
        validateEnclavePublicKeyBinding(signedStatement);

        // The health certificate attests the host, not a specific enclave: every VBS enclave on an attested host
        // produces a report signed by the same key. Confirm the report came from the production SQL Server enclave
        // before any session key is derived from it.
        validateEnclavePolicy(signedStatement);
    }

    /*-
     * Offsets of the ENCLAVE_IDENTITY fields within the signed statement (VBS_ENCLAVE_REPORT). The identity follows
     * Report Size (4B), Report Version (4B) and Enclave Data (64B), and is laid out as:
     *      OwnerId - 32B
     *      UniqueId - 32B (varies per enclave build, not checked)
     *      AuthorId - 32B
     *      FamilyId - 16B
     *      ImageId - 16B
     *      EnclaveSvn - 4B
     *      SecureKernelSvn - 4B
     *      PlatformSvn - 4B
     *      Flags - 4B
     *      SigningLevel - 4B
     *      Reserved - 4B
     */
    static final int ENCLAVE_IDENTITY_OFFSET = 72;
    static final int ENCLAVE_IDENTITY_SIZE = 152;
    static final int OWNER_ID_OFFSET = ENCLAVE_IDENTITY_OFFSET;
    static final int AUTHOR_ID_OFFSET = ENCLAVE_IDENTITY_OFFSET + 64;
    static final int FAMILY_ID_OFFSET = ENCLAVE_IDENTITY_OFFSET + 96;
    static final int IMAGE_ID_OFFSET = ENCLAVE_IDENTITY_OFFSET + 112;
    static final int ENCLAVE_SVN_OFFSET = ENCLAVE_IDENTITY_OFFSET + 128;
    static final int SECURE_KERNEL_SVN_OFFSET = ENCLAVE_IDENTITY_OFFSET + 132;
    static final int PLATFORM_SVN_OFFSET = ENCLAVE_IDENTITY_OFFSET + 136;
    static final int FLAGS_OFFSET = ENCLAVE_IDENTITY_OFFSET + 140;

    // Identity of the SQL Server Always Encrypted VBS enclave. Matches the expected policy used by
    // Microsoft.Data.SqlClient (VirtualSecureModeEnclaveProviderBase.ExpectedPolicy).
    private static final byte[] EXPECTED_OWNER_ID = {0x10, 0x20, 0x30, 0x40, 0x41, 0x31, 0x21, 0x11, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x00};
    private static final byte[] EXPECTED_AUTHOR_ID = {0x04, 0x37, (byte) 0xCA, (byte) 0xE2, 0x53, 0x7D, (byte) 0x8B,
            (byte) 0x9B, 0x07, 0x76, (byte) 0xB6, 0x1B, 0x11, (byte) 0xE6, (byte) 0xCE, (byte) 0xD3, (byte) 0xD2, 0x32,
            (byte) 0xE9, 0x30, (byte) 0x8F, 0x60, (byte) 0xE2, 0x1A, (byte) 0xDA, (byte) 0xB2, (byte) 0xFD, (byte) 0x91,
            (byte) 0xE3, (byte) 0xDA, (byte) 0x95, (byte) 0x98};
    private static final byte[] EXPECTED_FAMILY_ID = {(byte) 0xFE, (byte) 0xFE, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00};
    private static final byte[] EXPECTED_IMAGE_ID = {0x19, 0x17, 0x12, 0x00, 0x01, 0x05, 0x20, 0x13, 0x00, 0x05, 0x14,
            0x03, 0x12, 0x01, 0x22, 0x05};

    // Minimum security version numbers accepted; older builds are rejected.
    private static final long MIN_ENCLAVE_SVN = 0;
    private static final long MIN_SECURE_KERNEL_SVN = 0;
    private static final long MIN_PLATFORM_SVN = 1;

    // ENCLAVE_VBS_FLAG_NO_DEBUG: the enclave must not allow debugging.
    private static final int EXPECTED_FLAGS = 0;

    /*
     * Verifies that the enclave identity in the signed report matches the SQL Server Always Encrypted enclave: the
     * owner, author, family and image IDs must match, the security version numbers must meet the minimums, and the
     * enclave must not be debuggable. Must only be called after the report signature has been verified.
     */
    void validateEnclavePolicy(byte[] signedStatement) throws SQLServerException {
        if (null == signedStatement || signedStatement.length < ENCLAVE_IDENTITY_OFFSET + ENCLAVE_IDENTITY_SIZE) {
            SQLServerException.makeFromDriverError(null, this, SQLServerResource.getResource("R_InvalidEnclavePolicy"),
                    "0", false);
        }

        ByteBuffer statement = ByteBuffer.wrap(signedStatement).order(ByteOrder.LITTLE_ENDIAN);
        // SVNs are unsigned 32-bit values.
        long enclaveSvn = statement.getInt(ENCLAVE_SVN_OFFSET) & 0xFFFFFFFFL;
        long secureKernelSvn = statement.getInt(SECURE_KERNEL_SVN_OFFSET) & 0xFFFFFFFFL;
        long platformSvn = statement.getInt(PLATFORM_SVN_OFFSET) & 0xFFFFFFFFL;

        if (!regionEquals(signedStatement, OWNER_ID_OFFSET, EXPECTED_OWNER_ID)
                || !regionEquals(signedStatement, AUTHOR_ID_OFFSET, EXPECTED_AUTHOR_ID)
                || !regionEquals(signedStatement, FAMILY_ID_OFFSET, EXPECTED_FAMILY_ID)
                || !regionEquals(signedStatement, IMAGE_ID_OFFSET, EXPECTED_IMAGE_ID) || enclaveSvn < MIN_ENCLAVE_SVN
                || secureKernelSvn < MIN_SECURE_KERNEL_SVN || platformSvn < MIN_PLATFORM_SVN) {
            SQLServerException.makeFromDriverError(null, this, SQLServerResource.getResource("R_InvalidEnclavePolicy"),
                    "0", false);
        }

        if (EXPECTED_FLAGS != statement.getInt(FLAGS_OFFSET)) {
            SQLServerException.makeFromDriverError(null, this, SQLServerResource.getResource("R_EnclaveDebuggable"),
                    "0", false);
        }
    }

    // Compares expected.length bytes of src starting at offset with expected.
    private static boolean regionEquals(byte[] src, int offset, byte[] expected) {
        return MessageDigest.isEqual(Arrays.copyOfRange(src, offset, offset + expected.length), expected);
    }

    /*
     * Verifies that the enclave public key matches the value committed to by the signed report. Genuine VBS enclaves
     * place SHA-256(enclavePK) in the first 32 bytes of the Enclave Data (report data) field, so the two must match.
     */
    void validateEnclavePublicKeyBinding(byte[] signedStatement) throws SQLServerException, GeneralSecurityException {
        final int enclaveDataOffset = 8; // Report Size (4B) + Report Version (4B)
        final int reportDataLength = 32; // SHA-256 digest length

        if (null == signedStatement || null == enclavePK
                || signedStatement.length < enclaveDataOffset + reportDataLength) {
            SQLServerException.makeFromDriverError(null, this,
                    SQLServerResource.getResource("R_InvalidEnclaveStatementBinding"), "0", false);
        }

        byte[] reportData = new byte[reportDataLength];
        System.arraycopy(signedStatement, enclaveDataOffset, reportData, 0, reportDataLength);

        // Enclave Data must equal SHA-256(enclavePK) for the session key to match the attested enclave.
        byte[] expectedBinding = MessageDigest.getInstance("SHA-256").digest(enclavePK);
        if (!Arrays.equals(reportData, expectedBinding)) {
            SQLServerException.makeFromDriverError(null, this,
                    SQLServerResource.getResource("R_InvalidEnclaveStatementBinding"), "0", false);
        }
    }
}


class X509CertificateEntry {
    private static final long EIGHT_HOUR_IN_SECONDS = 28800;

    private byte[] certificates;
    private long timeCreatedInSeconds;

    X509CertificateEntry(byte[] b) {
        certificates = b;
        timeCreatedInSeconds = Instant.now().getEpochSecond();
    }

    boolean expired() {
        return (Instant.now().getEpochSecond() - timeCreatedInSeconds) > EIGHT_HOUR_IN_SECONDS;
    }

    byte[] getCertificates() {
        return certificates;
    }
}
