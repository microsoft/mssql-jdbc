package com.microsoft.sqlserver.jdbc;

/**
 * Provides SqlAuthenticationToken callback to be implemented by client code.
 *
 * During federated authentication, SQL Server supplies STSURL and SPN in the FEDAUTHINFO token. The driver passes
 * these values to the callback unchanged. They reflect the server's authentication configuration, and the callback
 * uses them according to its token acquisition requirements.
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
