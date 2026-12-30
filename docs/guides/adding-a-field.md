# Add a field to a generated app

This short guide uses the generated `users` app. The same flow applies to a
project created with `init --with users` or extended with `add users`: edit
the contract, regenerate bindings, migrate, then prove the value through both
HTTP and MCP.

1. **Edit the OpenAPI contract.** Add the field to the relevant schemas in
   `internal/users/openapi.yaml`, including validation constraints such as
   required fields and length limits.
2. **Regenerate the Go bindings.** Run:

   ```sh
   go generate ./internal/users/internal/ingress/api
   ```

   `api.gen.go` is generated from `openapi.yaml`; do not edit it by hand.
   `go generate ./...` regenerates all bindings, and `git diff` should show
   only the expected generated changes.
3. **Add the next numbered migration.** Create the next Goose file in
   `internal/db/migrations/`, for example `00006_profile_field.sql`, with
   `-- +goose Up` and `-- +goose Down` sections. Keep existing migration files
   and their versions unchanged. If the project's migration package checks a
   required schema version or readiness tables, update that check as well.
4. **Carry the field through the app.** Update the domain values and
   validation in `internal/users/internal/domain/`, the SQL reads and writes in
   `internal/users/internal/store/`, and the HTTP/MCP mappings in
   `internal/users/internal/ingress/`. Both transports must call the same
   domain use case; map domain errors to the existing Problem responses.
5. **Test the change.** Extend the `withUsers` tests in
   `internal/users/users_test.go` (and any relevant domain/store tests) to
   cover validation, persistence and the value returned by both HTTP and MCP.
   Run the project tests with a disposable Postgres database:

   ```sh
   FRAMEWORK_TEST_DATABASE_URL=postgres://... go test ./...
   ```

   Apply the new migration, verify existing data remains, and check that
   regenerating bindings again produces no diff.
