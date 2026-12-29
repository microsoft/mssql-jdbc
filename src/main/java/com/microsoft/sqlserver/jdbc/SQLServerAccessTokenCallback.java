package com.microsoft.sqlserver.jdbc;

/**
 * Provides SqlAuthenticationToken callback to be implemented by client code.
 *
 * During federated authentication, SQL Server supplies STSURL and SPN in the FEDAUTHINFO token. The driver passes
 * these values to the callback unchanged. Before requesting a token, the callback should verify any server-supplied
 * authority (including its tenant) and resource it uses against trusted application configuration. The callback sample
 * omits these application-specific checks.
 */
public interface SQLServerAccessTokenCallback {

    /**
     * For an example of callback usage, look under the project's code samples.
     *
     * Returns the access token for the authentication request
     *
     * @param stsurl
     *        - Server-supplied security token service URL (STSURL) used as the authentication authority.
     * @param spn
     *        - Server-supplied target resource identifier (SPN) used to acquire a token. This is not a Kerberos
     *        service principal name or an application's service-principal client ID.
     *
     * @return Returns a {@link SqlAuthenticationToken}.
     */
    SqlAuthenticationToken getAccessToken(String spn, String stsurl);
}
