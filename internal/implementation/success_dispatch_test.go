package implementation_test

import (
	"testing"

	"granja/internal/implementation"
)

// S8 dispatch facts (TASK-007 proposal §4 "Success", D8, slice 007e): success
// also needs no active invocation claim and no intended or dispatched effect.
// Their zero values pass; either one refuses under no_write_authority, checked
// with S8's attempt clause, before S9.
func TestClaimSuccessEvaluate(t *testing.T) {
	t.Run("zero dispatch facts pass", func(t *testing.T) {
		facts := satisfiedSuccessFacts()
		facts.ActiveClaims, facts.UnresolvedEffects = 0, 0
		if err := implementation.EvaluateSuccess(facts); err != nil {
			t.Fatalf("satisfied facts with no claim and no unresolved effect: %v", err)
		}
	})
	runSuccessCases(t, []successCase{
		{"an active claim", func(f *implementation.SuccessFacts) { f.ActiveClaims = 1 }, noWriteAuthority, false},
		{"an unresolved effect", func(f *implementation.SuccessFacts) { f.UnresolvedEffects = 1 }, noWriteAuthority, false},
		{"an active claim before S9", func(f *implementation.SuccessFacts) {
			f.ActiveClaims = 2
			withoutRow(purposeUsage)(f)
		}, noWriteAuthority, false},
		{"an unresolved effect before S9", func(f *implementation.SuccessFacts) {
			f.UnresolvedEffects = 1
			withoutRow(purposeUsage)(f)
		}, noWriteAuthority, false},
		{"S7 before an active claim", func(f *implementation.SuccessFacts) {
			f.ActiveClaims = 1
			withoutRow(purposePullRequest)(f)
		}, reviewedPRDelivery, false},
	})
}
