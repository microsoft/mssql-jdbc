package com.microsoft.sqlserver.jdbc;

/**
 * Provides SqlAuthenticationToken callback to be implemented by client code.
 *
 * During federated authentication, SQL Server supplies STSURL and SPN in the FEDAUTHINFO token. The driver passes
 * these values to the callback unchanged, without a fixed authority or resource allowlist, to support
 * customer-configured authentication systems. Protocol checks and callback-specific token acquisition requirements
 * still apply. Before using server-supplied values to select a cached token or request a new one, callbacks should
 * validate the values they use (such as the authority, tenant, or resource) against trusted application configuration
 * independent of that metadata.
 */
public interface SQLServerAccessTokenCallback {

    /**
     * For an example of callback usage, look under the project's code samples.
     * The access-token callback sample omits application-specific authority and resource trust checks.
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
