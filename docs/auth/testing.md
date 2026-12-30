# Verify authentication

Use this checklist as each [authentication flow](../auth.md) lands.
Record outcomes and timestamps only. Keep tokens, cookies and secrets out
of logs and test reports.

## Local issuer and isolated Postgres

- [ ] Complete the browser callback. Concurrent first sign-ins create one profile.
- [ ] Reject replayed callbacks, wrong state or nonce, and cross-origin writes.
- [ ] Log out. The old cookie fails immediately.
- [ ] Sign in on two browsers. Disable the account and verify a fresh login
  fails. Reactivate it and verify both old cookies still fail.
- [ ] Read the same profile from the browser, API and MCP. The local IDs match.
- [ ] Swap the API and MCP tokens. Reject both, plus insufficient scopes
  and machine clients calling personal endpoints.
- [ ] Future deletion flow: delete the project account. Both access tokens fail
  immediately, and a new login cannot silently recreate the profile.

## Live ChatGPT refresh

Use a disposable deployment and a [dedicated client](clients.md#chatgpt-and-mcp).

1. Connect ChatGPT, approve the requested permission and call `get_my_profile`.
2. Leave the connection idle beyond the access token lifetime. For a
   five-minute token, wait at least 310 seconds after the last refresh.
3. Call the tool again. Confirm the same profile and a refresh exchange with
   rotation in Logto. There should be no new interactive login.

If sign-in repeats, check the [public web client settings](../decisions/0003-chatgpt-refresh.md).

## Deployment

- [ ] Redeploy the Go app and confirm the issuer stays available.
- [ ] Check that failed migrations block startup and that the admin console,
  database and metrics ports are private.
- [ ] Recreate the disposable provider with the same volume. Verify that
  existing accounts can still sign in.
