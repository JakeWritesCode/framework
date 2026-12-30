package ingress

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"example.com/you/framework/identity"
	"example.com/you/framework/internal/scaffold/starter/internal/users/internal/domain"
)

const profileOutputSchema = `{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "type": "object",
  "properties": {
    "id": {
      "type": "string",
      "minLength": 1,
      "pattern": "\\S",
      "description": "Opaque profile identifier, unique within this app and unchanged across token refresh, reconnection, and display-metadata changes. Never reassigned to another profile."
    },
    "name": {
      "type": "string",
      "description": "Display name for the authenticated profile."
    }
  },
  "required": ["id"],
  "additionalProperties": false
}`

type getMyProfileInput struct{}

type profileOutput struct {
	ID   string `json:"id"`
	Name string `json:"name,omitempty"`
}

// RegisterTools registers the users MCP tools on the host's shared server.
func (h *HTTP) RegisterTools(server *mcp.Server) {
	if server == nil {
		return
	}
	notAllowed := false
	tool := &mcp.Tool{
		Name:         "get_my_profile",
		Title:        "Get my profile",
		Description:  "Return the profile represented by this request's authenticated credentials. The opaque id is unique within this app and remains unchanged across token refresh, reconnection, and display-metadata changes.",
		InputSchema:  json.RawMessage(`{"type":"object","properties":{},"additionalProperties":false}`),
		OutputSchema: json.RawMessage(profileOutputSchema),
		Annotations: &mcp.ToolAnnotations{
			ReadOnlyHint:    true,
			DestructiveHint: &notAllowed,
			OpenWorldHint:   &notAllowed,
		},
		Meta: mcp.Meta{"openai/profile": true},
	}
	mcp.AddTool(server, tool, h.GetMyProfile)
}

// GetMyProfile returns the authenticated user's profile as an MCP tool.
func (h *HTTP) GetMyProfile(
	ctx context.Context,
	req *mcp.CallToolRequest,
	_ getMyProfileInput,
) (*mcp.CallToolResult, profileOutput, error) {
	actor, err := actorFromToolRequest(req)
	if err != nil {
		return nil, profileOutput{}, safeToolError(err)
	}
	profile, err := h.users.Me(ctx, actor)
	if err != nil {
		return nil, profileOutput{}, safeToolError(err)
	}
	output := profileOutput{ID: profile.ID}
	if profile.DisplayName != "" {
		output.Name = profile.DisplayName
	}
	return nil, output, nil
}

func actorFromToolRequest(req *mcp.CallToolRequest) (identity.Actor, error) {
	if req == nil || req.Extra == nil || req.Extra.TokenInfo == nil {
		return identity.Actor{}, identity.ErrNoActor
	}
	userID := req.Extra.TokenInfo.UserID
	if strings.TrimSpace(userID) == "" {
		return identity.Actor{}, identity.ErrNoActor
	}
	return identity.Actor{UserID: userID}, nil
}

func safeToolError(err error) error {
	switch {
	case errors.Is(err, identity.ErrNoActor):
		return errors.New("authentication is required")
	case errors.Is(err, domain.ErrProfileNotFound):
		return errors.New("profile not found")
	default:
		slog.Error("mcp tool failed", "tool", "get_my_profile", "error", err)
		return errors.New("an unexpected error occurred")
	}
}
