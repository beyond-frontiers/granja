package workspace

import (
	"context"

	"granja/internal/authority"
	"granja/internal/repository"
)

// Records are the run records the attempt lifecycle reads and writes
// (proposal §9, Amendment A1). *repository.RunControlRepository satisfies it;
// the package never writes a table itself, and the repository never calls it.
type Records interface {
	Load(ctx context.Context, runID string) (*repository.RunControl, error)
	ResolveAttemptTarget(ctx context.Context, attemptID string) (authority.Target, error)
	WorkspaceFacts(ctx context.Context, runID, attemptID string) (*repository.WorkspaceFacts, error)
	Workspace(ctx context.Context, runID, attemptID string) (*repository.Workspace, error)
	AcceptedHeads(ctx context.Context, runID string) ([]repository.AcceptedHead, error)
	BeginWorkspace(ctx context.Context, runID, attemptID string, prerequisites []repository.WorkspacePrerequisite,
		inputCommit string) (*repository.Workspace, error)
	MarkWorkspaceReady(ctx context.Context, runID, attemptID string) (*repository.Workspace, error)
	RecordWorkspaceImport(ctx context.Context, runID, attemptID, candidateCommit string) (*repository.Workspace, error)
	RecordWorkspaceRemoval(ctx context.Context, runID, attemptID string) (*repository.Workspace, error)
}

var _ Records = (*repository.RunControlRepository)(nil)
