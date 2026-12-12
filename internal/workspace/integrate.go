package workspace

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"granja/internal/implementation"
)

// The fixed author and committer of every integration commit (D4).
const (
	integrationName  = "Granja"
	integrationEmail = "granja@localhost"
)

// ErrCandidateNotDescendant: the attempt's candidate does not descend from the
// attempt's recorded input commit.
var ErrCandidateNotDescendant = errors.New("workspace: candidate does not descend from its input commit")

// IntegrationConflictError: merging Right into Left conflicts. Left is the
// integration so far (the base, a head passed in, or a Granja integration
// commit of the heads before Right); Right is always one of the heads passed
// in. Only objects were written: no ref, no merge state.
type IntegrationConflictError struct {
	Left  string
	Right string
	Paths []string // the conflicted paths, as merge-tree names them
}

func (e *IntegrationConflictError) Error() string {
	return fmt.Sprintf("workspace: integrating %s into %s conflicts on %s", e.Right, e.Left, strings.Join(e.Paths, ", "))
}

// Integration is an integrated commit and the heads it was built from.
type Integration struct {
	Head  string
	Heads []string // every head passed in, normalized, in the order integrated; Head contains each
}

// Integrate builds the integration of heads, in the order given, on top of base
// in the run repository repo (proposal §4, D4). Each head fast-forwards the
// integration when it descends from it, is skipped when the integration already
// contains it, and is otherwise merged with `git merge-tree --write-tree` and a
// `git commit-tree` whose parents are the integration so far and the head, with
// the fixed Granja identity and the later parent's committer date, so the same
// inputs always give the same commit. A conflict is *IntegrationConflictError.
// Every input must be the full ID of a commit object in repo (ErrUnknownCommit);
// all are checked before anything is merged. It only adds objects: no ref, no
// working tree, no lock.
func Integrate(ctx context.Context, git *Git, repo, base string, heads []string) (Integration, error) {
	base, err := requireCommit(ctx, git, repo, base)
	if err != nil {
		return Integration{}, err
	}
	normalized := make([]string, len(heads))
	for i, head := range heads {
		if normalized[i], err = requireCommit(ctx, git, repo, head); err != nil {
			return Integration{}, err
		}
	}
	integrated := base
	for _, head := range normalized {
		if fastForward, err := isAncestor(ctx, git, repo, integrated, head); err != nil {
			return Integration{}, err
		} else if fastForward {
			integrated = head
			continue
		}
		if contained, err := isAncestor(ctx, git, repo, head, integrated); err != nil {
			return Integration{}, err
		} else if contained {
			continue
		}
		if integrated, err = mergeCommit(ctx, git, repo, integrated, head); err != nil {
			return Integration{}, err
		}
	}
	return Integration{Head: integrated, Heads: normalized}, nil
}

// requireCommit returns commit's normalized ID when it is the full ID of a
// commit object in repo; nothing is resolved or peeled.
func requireCommit(ctx context.Context, git *Git, repo, commit string) (string, error) {
	normalized, ok := implementation.NormalizeObjectID(commit)
	if !ok {
		return "", fmt.Errorf("%w: %q is not a full object ID", ErrUnknownCommit, commit)
	}
	out, err := git.run(ctx, git.home, "--git-dir="+repo, "rev-parse", "--verify", "-q", "--end-of-options", normalized+"^{commit}")
	if exitCode(err) == 1 || (err == nil && strings.TrimSpace(string(out)) != normalized) {
		return "", fmt.Errorf("%w: %s", ErrUnknownCommit, normalized)
	}
	if err != nil {
		return "", fmt.Errorf("workspace: read commit %s: %w", normalized, err)
	}
	return normalized, nil
}

// isAncestor reports whether ancestor is descendant or one of its ancestors:
// `git merge-base --is-ancestor` exit 0 is yes, 1 is no, and anything else
// (128 for an unknown object) is an error, never "no".
func isAncestor(ctx context.Context, git *Git, repo, ancestor, descendant string) (bool, error) {
	_, err := git.run(ctx, git.home, "--git-dir="+repo, "merge-base", "--is-ancestor", ancestor, descendant)
	if err == nil {
		return true, nil
	}
	if exitCode(err) == 1 {
		return false, nil
	}
	return false, fmt.Errorf("workspace: is %s an ancestor of %s: %w", ancestor, descendant, err)
}

// mergeCommit merges right into left without a working tree and returns the
// integration commit; a conflict is *IntegrationConflictError.
func mergeCommit(ctx context.Context, git *Git, repo, left, right string) (string, error) {
	out, err := git.run(ctx, git.home, "--git-dir="+repo, "merge-tree", "--write-tree", "--no-messages", "--name-only", "-z", left, right)
	// Output: the tree ID, then on a conflict the conflicted paths, each NUL-terminated.
	fields := strings.Split(string(bytes.TrimSuffix(out, []byte{0})), "\x00")
	tree, validTree := implementation.NormalizeObjectID(fields[0])
	switch {
	case err == nil && validTree && len(fields) == 1:
	case exitCode(err) == 1 && validTree:
		return "", &IntegrationConflictError{Left: left, Right: right, Paths: fields[1:]}
	case err == nil:
		return "", fmt.Errorf("workspace: merge-tree %s %s: unexpected output %q", left, right, out)
	default:
		return "", fmt.Errorf("workspace: merge-tree %s %s: %w", left, right, err)
	}
	date, err := laterCommitterDate(ctx, git, repo, left, right)
	if err != nil {
		return "", err
	}
	identity := []string{
		"GIT_AUTHOR_NAME=" + integrationName,
		"GIT_AUTHOR_EMAIL=" + integrationEmail,
		"GIT_AUTHOR_DATE=" + date,
		"GIT_COMMITTER_NAME=" + integrationName,
		"GIT_COMMITTER_EMAIL=" + integrationEmail,
		"GIT_COMMITTER_DATE=" + date,
	}
	out, err = git.runWithEnv(ctx, git.home, identity, "--git-dir="+repo, "commit-tree", tree, "-p", left, "-p", right, "-m", "granja: integrate "+right)
	if err != nil {
		return "", fmt.Errorf("workspace: commit the integration of %s into %s: %w", right, left, err)
	}
	commit, ok := implementation.NormalizeObjectID(strings.TrimSpace(string(out)))
	if !ok {
		return "", fmt.Errorf("workspace: commit-tree printed %q", out)
	}
	return commit, nil
}

// laterCommitterDate is the later of two commits' committer dates, as Git's raw
// "@<unix seconds> +0000" date. The "@" makes Git read the number as seconds
// whatever its size: without it, Git reads a number below 100000000 as a
// calendar date or refuses it ("20070606 +0000" is an invalid date format).
func laterCommitterDate(ctx context.Context, git *Git, repo string, commits ...string) (string, error) {
	var latest int64
	for _, commit := range commits {
		out, err := git.run(ctx, git.home, "--git-dir="+repo, "log", "-1", "--format=%ct", "--end-of-options", commit)
		if err != nil {
			return "", fmt.Errorf("workspace: committer date of %s: %w", commit, err)
		}
		seconds, err := strconv.ParseInt(strings.TrimSpace(string(out)), 10, 64)
		if err != nil {
			return "", fmt.Errorf("workspace: committer date of %s: %w", commit, err)
		}
		latest = max(latest, seconds)
	}
	return "@" + strconv.FormatInt(latest, 10) + " +0000", nil
}

// planHead is a task's head at its plan position.
type planHead struct {
	position int
	head     string
}

// taskCandidate is the recorded values of an attempt whose candidate is checked
// for task-level integration: the run's base, the attempt's input commit and
// candidate, and its task's plan position.
type taskCandidate struct {
	base, input, candidate string
	position               int
}

// checkTaskIntegration is the task-level integration check over recorded values
// (§4): the candidate is a commit in the run repository (imported), it descends
// from the input commit (ErrCandidateNotDescendant), and the integration of the
// accepted heads so far and the candidate, in plan position order, is
// conflict-free (*IntegrationConflictError). It returns that integration.
func checkTaskIntegration(ctx context.Context, git *Git, repo string, task taskCandidate, accepted []planHead) (Integration, error) {
	input, err := requireCommit(ctx, git, repo, task.input)
	if err != nil {
		return Integration{}, fmt.Errorf("input commit: %w", err)
	}
	candidate, err := requireCommit(ctx, git, repo, task.candidate)
	if err != nil {
		return Integration{}, fmt.Errorf("candidate: %w", err)
	}
	if descends, err := isAncestor(ctx, git, repo, input, candidate); err != nil {
		return Integration{}, err
	} else if !descends {
		return Integration{}, fmt.Errorf("%w: candidate %s, input %s", ErrCandidateNotDescendant, candidate, input)
	}
	ordered := append(slices.Clone(accepted), planHead{position: task.position, head: candidate})
	slices.SortStableFunc(ordered, func(a, b planHead) int { return cmp.Compare(a.position, b.position) })
	heads := make([]string, len(ordered))
	for i, entry := range ordered {
		if i > 0 && entry.position == ordered[i-1].position {
			return Integration{}, fmt.Errorf("workspace: two heads at plan position %d", entry.position)
		}
		heads[i] = entry.head
	}
	return Integrate(ctx, git, repo, task.base, heads)
}
