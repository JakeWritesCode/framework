package scaffold

import "embed"

// appTemplateFS embeds the explicit list of files used by startapp. Keep this
// list in sync with appTemplateManifest; tests verify that no other file is
// packaged.
//
//go:embed apptemplate/app.go.tmpl
//go:embed apptemplate/domain.go.tmpl
//go:embed apptemplate/store.go.tmpl
//go:embed apptemplate/ingress_http.go.tmpl
//go:embed apptemplate/ingress_mcp.go.tmpl
//go:embed apptemplate/api.go.tmpl
//go:embed apptemplate/oapi-codegen.yaml
//go:embed apptemplate/api.gen.go
//go:embed apptemplate/openapi.yaml
//go:embed apptemplate/events.go.tmpl
//go:embed apptemplate/test.go.tmpl
//go:embed apptemplate/migration.sql.tmpl
var appTemplateFS embed.FS

type appTemplateFile struct {
	Target    string
	Source    string
	Migration bool
}

var appTemplateManifest = []appTemplateFile{
	{Target: "internal/__NAME__/app.go", Source: "apptemplate/app.go.tmpl"},
	{Target: "internal/__NAME__/internal/domain/domain.go", Source: "apptemplate/domain.go.tmpl"},
	{Target: "internal/__NAME__/internal/store/store.go", Source: "apptemplate/store.go.tmpl"},
	{Target: "internal/__NAME__/internal/ingress/http.go", Source: "apptemplate/ingress_http.go.tmpl"},
	{Target: "internal/__NAME__/internal/ingress/mcp.go", Source: "apptemplate/ingress_mcp.go.tmpl"},
	{Target: "internal/__NAME__/internal/ingress/api/api.go", Source: "apptemplate/api.go.tmpl"},
	{Target: "internal/__NAME__/internal/ingress/api/oapi-codegen.yaml", Source: "apptemplate/oapi-codegen.yaml"},
	{Target: "internal/__NAME__/internal/ingress/api/api.gen.go", Source: "apptemplate/api.gen.go"},
	{Target: "internal/__NAME__/openapi.yaml", Source: "apptemplate/openapi.yaml"},
	{Target: "internal/__NAME__/events/events.go", Source: "apptemplate/events.go.tmpl"},
	{Target: "internal/__NAME__/__NAME___test.go", Source: "apptemplate/test.go.tmpl"},
	{Migration: true, Source: "apptemplate/migration.sql.tmpl"},
}
