package ingress

import (
	"errors"
	"testing"

	"github.com/getkin/kin-openapi/openapi3"
	"github.com/getkin/kin-openapi/openapi3filter"

	"github.com/JakeWritesCode/framework/identity"
)

func TestAuthorizeCredentialBindsSchemeKindAndScopes(t *testing.T) {
	bearerScheme := &openapi3.SecurityScheme{Type: "oauth2"}
	cookieScheme := &openapi3.SecurityScheme{Type: "apiKey", In: "cookie", Name: identity.SessionCookieName}
	readActor := identity.Actor{
		UserID:     "user-1",
		Credential: identity.CredentialBearer,
		Scopes:     []string{identity.APIScopeProfileRead},
	}
	sessionActor := identity.Actor{UserID: "user-1", Credential: identity.CredentialSession}

	cases := []struct {
		name       string
		actor      identity.Actor
		input      *openapi3filter.AuthenticationInput
		wantErr    error
		wantScopes []string
	}{
		{
			name:  "bearer read token on GET read scope",
			actor: readActor,
			input: &openapi3filter.AuthenticationInput{
				SecurityScheme: bearerScheme,
				Scopes:         []string{identity.APIScopeProfileRead},
			},
		},
		{
			name:  "bearer read token on PATCH write scope",
			actor: readActor,
			input: &openapi3filter.AuthenticationInput{
				SecurityScheme: bearerScheme,
				Scopes:         []string{identity.APIScopeProfileWrite},
			},
			wantErr:    identity.ErrInsufficientScope,
			wantScopes: []string{identity.APIScopeProfileWrite},
		},
		{
			name:  "session on cookie scheme",
			actor: sessionActor,
			input: &openapi3filter.AuthenticationInput{SecurityScheme: cookieScheme},
		},
		{
			name:    "bearer token cannot satisfy cookie scheme",
			actor:   readActor,
			input:   &openapi3filter.AuthenticationInput{SecurityScheme: cookieScheme},
			wantErr: identity.ErrNoActor,
		},
		{
			name:  "session cannot satisfy bearer scheme",
			actor: sessionActor,
			input: &openapi3filter.AuthenticationInput{
				SecurityScheme: bearerScheme,
				Scopes:         []string{identity.APIScopeProfileRead},
			},
			wantErr: identity.ErrNoActor,
		},
		{
			name:    "missing scheme fails closed",
			actor:   readActor,
			input:   &openapi3filter.AuthenticationInput{},
			wantErr: identity.ErrNoActor,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := authorizeCredential(tc.actor, tc.input)
			if tc.wantErr == nil {
				if err != nil {
					t.Fatalf("authorizeCredential error = %v", err)
				}
				return
			}
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("authorizeCredential error = %v, want %v", err, tc.wantErr)
			}
			if len(tc.wantScopes) > 0 {
				var scopeErr *identity.ScopeError
				if !errors.As(err, &scopeErr) {
					t.Fatalf("error = %v, want *identity.ScopeError", err)
				}
				if len(scopeErr.Required) != len(tc.wantScopes) || scopeErr.Required[0] != tc.wantScopes[0] {
					t.Fatalf("required scopes = %v, want %v", scopeErr.Required, tc.wantScopes)
				}
			}
		})
	}
}
