package workspace

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

var (
	// ErrInvalidSource: the resolver returned something other than a clean absolute
	// local path, or a path holding the path-list separator.
	ErrInvalidSource = errors.New("workspace: source is not a clean absolute local path")
	// ErrInvalidBranch: the branch name, or the registered default used for an
	// empty name, is not a valid refs/heads/<name> by Git's rules or starts with '-'.
	ErrInvalidBranch = errors.New("workspace: invalid branch name")
)

// Source is an operator-provided local repository that Granja only reads.
type Source struct {
	Path          string // absolute path of the repository
	DefaultBranch string // the project's registered default branch
}

// SourceResolver locates a project's source repository (proposal Q2). TASK-008
// ships only a test fixture; the real resolver belongs to the wiring task.
type SourceResolver interface {
	Source(ctx context.Context, projectID string) (Source, error)
}

// resolveSource returns the project's source and the branch to read: baseBranch,
// or the registered default when baseBranch is empty, validated either way.
func (m *Manager) resolveSource(ctx context.Context, projectID, baseBranch string) (Source, string, error) {
	source, err := m.sources.Source(ctx, projectID)
	if err != nil {
		return Source{}, "", fmt.Errorf("workspace: resolve the source of project %q: %w", projectID, err)
	}
	// GIT_CEILING_DIRECTORIES is a path list: a separator in the path would split the ceiling.
	if !filepath.IsAbs(source.Path) || filepath.Clean(source.Path) != source.Path ||
		strings.ContainsRune(source.Path, 0) || strings.ContainsRune(source.Path, os.PathListSeparator) {
		return Source{}, "", fmt.Errorf("%w: %q", ErrInvalidSource, source.Path)
	}
	branch := baseBranch
	if branch == "" {
		branch = source.DefaultBranch
	}
	if err := m.validateBranch(ctx, branch); err != nil {
		return Source{}, "", err
	}
	return source, branch, nil
}

// validateBranch applies `git check-ref-format refs/heads/<name>` (not the
// --branch form, which expands @{-N}) and refuses a leading '-'.
func (m *Manager) validateBranch(ctx context.Context, branch string) error {
	if branch == "" || strings.HasPrefix(branch, "-") || strings.ContainsRune(branch, 0) {
		return fmt.Errorf("%w: %q", ErrInvalidBranch, branch)
	}
	_, err := m.git.run(ctx, m.git.home, "check-ref-format", "refs/heads/"+branch)
	if exitCode(err) == 1 {
		return fmt.Errorf("%w: %q", ErrInvalidBranch, branch)
	}
	return err
}
