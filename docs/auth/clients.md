# Register project clients in Logto

Create fresh registrations in each environment. Replace the example hosts
with the project's public HTTPS origins. Use exact callback URLs.

## Browser

Create a traditional web application with a confidential client.

| Setting | Value |
| --- | --- |
| Redirect URI | `https://app.example.com/auth/callback` |
| Post-logout URI | `https://app.example.com/` |
| Scopes | `openid profile`, plus `email` only when needed |
| Flow | Authorization code with S256 PKCE |

## Direct API

Create the resource `https://app.example.com/v1` with `profile:read` and
`profile:write`. Give eligible users the appropriate permissions through a
role. Set access tokens to expire after five minutes.

For a script acting as a user, register a separate client and enable token
exchange on that client only. Exchange the [Logto personal access token](https://docs.logto.io/user-management/personal-access-token)
at the issuer and send the resulting access token to the API. For unattended
service operations, grant a machine client only the permissions it needs.

## ChatGPT and MCP

1. Create the resource `https://mcp.example.com/mcp`. Grant eligible users
   `profile:read` and set a five-minute access token lifetime.
2. Register a [third-party SPA](https://docs.logto.io/use-cases/ai/mcp-server-enable-third-party-ai-agent-access)
   with the exact redirect URI shown by the [ChatGPT client](https://developers.openai.com/plugins/build/auth).
   Select token endpoint authentication `none`. Leave the client secret empty.
3. Require S256 PKCE, explicit consent and refresh token rotation. Limit
   consent to the required MCP permissions.
4. If the connector omits `offline_access` or the consent prompt, enable
   `alwaysIssueRefreshToken=true` for this client only. Reconnect after
   changes. See [why the client type matters](../decisions/0003-chatgpt-refresh.md).

### Host routing

Expose only these paths on the MCP host.

| Path | Purpose |
| --- | --- |
| `/mcp` | Streamable HTTP endpoint. The profile tool requires `profile:read`. |
| `/.well-known/oauth-protected-resource/mcp` | Public resource metadata for the MCP endpoint |
| `/.well-known/oauth-protected-resource` | Root alias for the same metadata |

The [resource metadata](https://modelcontextprotocol.io/specification/latest/basic/authorization)
advertises the exact MCP resource, Logto issuer and supported scopes including
`offline_access`. The 401 bearer challenge points to this metadata. Keep
browser and API routes on the app host.

Next, [verify the three clients](testing.md).
