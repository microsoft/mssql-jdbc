/*
 * Microsoft JDBC Driver for SQL Server Copyright(c) Microsoft Corporation All rights reserved. This program is made
 * available under the terms of the MIT License. See the LICENSE file in the project root for more information.
 */

package com.microsoft.sqlserver.jdbc;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URL;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.Paths;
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
import java.util.Base64;
import java.util.Collection;
import java.util.concurrent.ConcurrentHashMap;

import javax.net.ssl.HttpsURLConnection;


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
    private final byte[] signingCertificates;
    private final String signingTrustIdentity;

    /**
     * Creates an HGS provider that retrieves signing certificates over authenticated HTTPS.
     */
    public SQLServerVSMEnclaveProvider() {
        signingCertificates = null;
        signingTrustIdentity = "https";
    }

    SQLServerVSMEnclaveProvider(String certificatePath) throws SQLServerException {
        if (null == certificatePath || certificatePath.isEmpty()) {
            signingCertificates = null;
            signingTrustIdentity = "https";
        } else {
            try (InputStream input = Files.newInputStream(Paths.get(certificatePath))) {
                Collection<? extends java.security.cert.Certificate> certificates = CertificateFactory
                        .getInstance("X.509").generateCertificates(input);
                if (certificates.isEmpty()) {
                    throw new CertificateException(SQLServerException.getErrString("R_HgsSigningCertificateError"));
                }
                ByteArrayOutputStream encoded = new ByteArrayOutputStream();
                for (java.security.cert.Certificate certificate : certificates) {
                    ((X509Certificate) certificate).checkValidity();
                    encoded.write(certificate.getEncoded());
                }
                signingCertificates = encoded.toByteArray();
                // Identify the loaded contents, not the path: replacing a bundle must not reuse an older session.
                signingTrustIdentity = "provisioned:" + Base64.getEncoder()
                        .encodeToString(MessageDigest.getInstance("SHA-256").digest(signingCertificates));
            } catch (IOException | GeneralSecurityException | InvalidPathException e) {
                throw new SQLServerException(SQLServerException.getErrString("R_HgsSigningCertificateError"), null, 0,
                        e);
            }
        }
    }

    @Override
    public void getAttestationParameters(String url) throws SQLServerException {
        if (null == vsmParams) {
            validateAttestationUrl(url);
            attestationUrl = url;
            vsmParams = new VSMAttestationParameters();
        }
    }

    private void validateAttestationUrl(String url) throws SQLServerException {
        try {
            URI endpoint = new URI(null == url ? "" : url);
            String scheme = endpoint.getScheme();
            if ((!"https".equalsIgnoreCase(scheme) && !"http".equalsIgnoreCase(scheme)) || null == endpoint.getHost()
                    || null != endpoint.getRawUserInfo() || null != endpoint.getRawQuery()
                    || null != endpoint.getRawFragment() || endpoint.getPort() > 65535 || endpoint.getPort() == 0) {
                throw new SQLServerException(SQLServerException.getErrString("R_HgsAttestationUrlError"), null);
            }
            if ("http".equalsIgnoreCase(scheme) && null == signingCertificates) {
                throw new SQLServerException(SQLServerException.getErrString("R_HgsHttpsRequired"), null);
            }
        } catch (URISyntaxException e) {
            throw new SQLServerException(SQLServerException.getErrString("R_HgsAttestationUrlError"), null, 0, e);
        }
    }

    String getSessionCacheKey(String serverName, String catalog) {
        StringBuilder key = new StringBuilder();
        // Length prefixes keep endpoint and policy boundaries unambiguous in the shared cache.
        for (String part : new String[] {serverName, catalog, attestationUrl, signingTrustIdentity}) {
            key.append(null == part ? -1 : part.length()).append(':');
            if (null != part) {
                key.append(part);
            }
        }
        return key.toString();
    }

    @Override
    public ArrayList<byte[]> createEnclaveSession(SQLServerConnection connection, SQLServerStatement statement,
            String userSql, String preparedTypeDefinitions, Parameter[] params,
            ArrayList<String> parameterNames) throws SQLServerException {
        hgsResponse = null;
        validateAttestationUrl(attestationUrl);
        String keyLookup = getSessionCacheKey(connection.getServerName(), connection.getCatalog());
        EnclaveCacheEntry entry = enclaveCache.getSession(keyLookup);
        if (null != entry) {
            this.enclaveSession = entry.getEnclaveSession();
            this.vsmParams = (VSMAttestationParameters) entry.getBaseAttestationRequest();
        }
        try {
            ArrayList<byte[]> b = describeParameterEncryption(connection, statement, userSql, preparedTypeDefinitions,
                    params, parameterNames);
            if (null != hgsResponse && !connection.enclaveEstablished()) {
                try {
                    enclaveSession = new EnclaveSession(hgsResponse.getSessionID(),
                            vsmParams.createSessionSecret(hgsResponse.getDHpublicKey()));
                    enclaveCache.addEntry(keyLookup, vsmParams, enclaveSession);
                } catch (GeneralSecurityException e) {
                    SQLServerException.makeFromDriverError(connection, this, e.getLocalizedMessage(), "0", false, e);
                }
            }
            return b;
        } finally {
            // A candidate belongs to one attempt, including failures after validation while closing SQL resources.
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
        hgsResponse = null;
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
            if (null == signingCertificates) {
                // Only publish downloaded signing material after the complete attestation has passed.
                certificateCache.putIfAbsent(attestationUrl, new X509CertificateEntry(attestationCerts));
            }
        } catch (IOException | GeneralSecurityException e) {
            SQLServerException.makeFromDriverError(null, this, e.getLocalizedMessage(), "0", false, e);
        }
    }

    private static ConcurrentHashMap<String, X509CertificateEntry> certificateCache = new ConcurrentHashMap<>();

    byte[] getAttestationCertificates() throws IOException, SQLServerException {
        validateAttestationUrl(attestationUrl);
        if (null != signingCertificates) {
            // HTTP deployments use only administrator-provisioned signers; never merge downloaded certificates.
            return signingCertificates.clone();
        }
        byte[] certData = null;
        X509CertificateEntry cacheEntry = certificateCache.get(attestationUrl);
        if (null != cacheEntry && !cacheEntry.expired()) {
            certData = cacheEntry.getCertificates();
        } else if (null != cacheEntry && cacheEntry.expired()) {
            certificateCache.remove(attestationUrl, cacheEntry);
        }

        if (null == certData) {
            URL url = new URL(attestationUrl + "/attestationservice.svc/v2.0/signingCertificates/");
            certData = readSigningCertificates((HttpsURLConnection) url.openConnection());
        }
        return certData;
    }

    static byte[] readSigningCertificates(HttpsURLConnection connection) throws IOException {
        // A redirect must not transfer signing trust to a different endpoint, even if it also uses HTTPS.
        connection.setInstanceFollowRedirects(false);
        try {
            if (HttpURLConnection.HTTP_OK != connection.getResponseCode()) {
                throw new IOException(SQLServerException.getErrString("R_HgsSigningCertificateResponseError"));
            }
            try (InputStream input = connection.getInputStream();
                    ByteArrayOutputStream output = new ByteArrayOutputStream()) {
                byte[] buffer = new byte[4096];
                int count;
                while (-1 != (count = input.read(buffer))) {
                    if (output.size() + count > 1024 * 1024) {
                        throw new IOException(SQLServerException.getErrString("R_HgsSigningCertificateResponseError"));
                    }
                    output.write(buffer, 0, count);
                }
                String json = new String(output.toByteArray(), StandardCharsets.UTF_8).trim();
                if (!json.startsWith("[") || !json.endsWith("]") || json.length() <= 2) {
                    throw new IOException(SQLServerException.getErrString("R_HgsSigningCertificateResponseError"));
                }
                String[] values = json.substring(1, json.length() - 1).split(",", -1);
                byte[] certificates = new byte[values.length];
                for (int i = 0; i < values.length; i++) {
                    int value = Integer.parseInt(values[i].trim());
                    if (value < 0 || value > 255) {
                        throw new NumberFormatException();
                    }
                    certificates[i] = (byte) value;
                }
                return certificates;
            }
        } catch (NumberFormatException e) {
            throw new IOException(SQLServerException.getErrString("R_HgsSigningCertificateResponseError"), e);
        } finally {
            connection.disconnect();
        }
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
            // Check the cache for metadata for Always Encrypted versions 1 and 3, when there are parameters to check.
            if (connection.getServerColumnEncryptionVersion() == ColumnEncryptionVersion.AE_V2 || params == null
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
                                VSMAttestationResponse candidate = new VSMAttestationResponse(hgsRs.getBytes(1));
                                validateAttestationResponse(candidate);
                                hgsResponse = candidate;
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
        ByteBuffer response = (null != b) ? ByteBuffer.wrap(b).order(ByteOrder.LITTLE_ENDIAN) : null;
        if (null != response) {
            this.totalSize = response.getInt();
            this.identitySize = response.getInt();
            int healthReportSize = response.getInt();
            int enclaveReportSize = response.getInt();

            enclavePK = new byte[identitySize];
            healthReportCertificate = new byte[healthReportSize];
            enclaveReportPackage = new byte[enclaveReportSize];

            response.get(enclavePK, 0, identitySize);
            response.get(healthReportCertificate, 0, healthReportSize);
            response.get(enclaveReportPackage, 0, enclaveReportSize);

            this.sessionInfoSize = response.getInt();
            response.get(sessionID, 0, 8);
            this.dhpkSize = response.getInt();
            this.dhpkSsize = response.getInt();

            dhPublicKey = new byte[dhpkSize];
            publicKeySig = new byte[dhpkSsize];

            response.get(dhPublicKey, 0, dhpkSize);
            response.get(publicKeySig, 0, dhpkSsize);
        }

        if (null == response || 0 != response.remaining()) {
            SQLServerException.makeFromDriverError(null, this,
                    SQLServerResource.getResource("R_EnclaveResponseLengthError"), "0", false);
        }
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
        ByteBuffer enclaveReportPackageBuffer = ByteBuffer.wrap(enclaveReportPackage).order(ByteOrder.LITTLE_ENDIAN);
        enclaveReportPackageBuffer.getInt(); // packageSize
        enclaveReportPackageBuffer.getInt(); // version
        enclaveReportPackageBuffer.getInt(); // signatureScheme
        int signedStatementSize = enclaveReportPackageBuffer.getInt();
        int signatureSize = enclaveReportPackageBuffer.getInt();
        enclaveReportPackageBuffer.getInt(); // reserved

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

        // Signature is verified; now confirm the enclave public key is the one committed to by the signed report.
        validateEnclavePublicKeyBinding(signedStatement);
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
