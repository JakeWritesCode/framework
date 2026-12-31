package domain

import (
	"context"
	"errors"
	"testing"

	"github.com/JakeWritesCode/framework/identity"
	"github.com/JakeWritesCode/framework/internal/scaffold/starter/internal/users/events"
)

type stubProfiles struct{}

func (stubProfiles) Profile(context.Context, string) (Profile, error) {
	return Profile{}, ErrProfileNotFound
}

func (stubProfiles) UpdateProfile(_ context.Context, userID, name string) (Profile, error) {
	return Profile{ID: userID, DisplayName: name}, nil
}

type stubAccountRepo struct {
	deleted   bool
	deletedID string
	fact      events.UserDeletedV1
}

func (*stubAccountRepo) EnsureAccount(context.Context, identity.ExternalIdentity) (identity.Account, error) {
	return identity.Account{}, nil
}

func (*stubAccountRepo) ActiveSession(context.Context, string, int64) (bool, error) {
	return true, nil
}

func (*stubAccountRepo) ActiveAccount(context.Context, string, string) (identity.Account, error) {
	return identity.Account{}, nil
}
func (*stubAccountRepo) DisableAccount(context.Context, string) error    { return nil }
func (*stubAccountRepo) ReactivateAccount(context.Context, string) error { return nil }
func (r *stubAccountRepo) DeleteAccount(_ context.Context, userID string, fact events.UserDeletedV1) error {
	r.deleted = true
	r.deletedID = userID
	r.fact = fact
	return nil
}

type denyDeletePolicy struct{}

func (denyDeletePolicy) AllowOnboarding(context.Context, identity.ExternalIdentity) error {
	return nil
}

func (denyDeletePolicy) AllowDeletion(context.Context, identity.Actor) error {
	return errors.New("policy says no")
}

func TestDeleteMeEnforcesPolicyAndPassesTypedFact(t *testing.T) {
	actor := identity.Actor{UserID: "user-1"}
	deniedRepo := &stubAccountRepo{}
	denied := New(stubProfiles{}, deniedRepo, nil, denyDeletePolicy{})
	if err := denied.DeleteMe(context.Background(), actor); !errors.Is(err, ErrDeletionDenied) {
		t.Fatalf("denied DeleteMe error = %v, want ErrDeletionDenied", err)
	}
	if deniedRepo.deleted {
		t.Fatal("denied DeleteMe called the repository")
	}

	repo := &stubAccountRepo{}
	svc := New(stubProfiles{}, repo, nil, NewPolicy())
	if err := svc.DeleteMe(context.Background(), actor); err != nil {
		t.Fatalf("DeleteMe error = %v", err)
	}
	if !repo.deleted || repo.deletedID != actor.UserID {
		t.Fatalf("repository deletion = %v/%q", repo.deleted, repo.deletedID)
	}
	if repo.fact.UserID != actor.UserID {
		t.Fatalf("deletion fact = %+v", repo.fact)
	}
}
