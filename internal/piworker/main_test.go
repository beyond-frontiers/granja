package piworker

import (
	"fmt"
	"os"
	"testing"
)

// TestMain runs the test binary as a separate owner process when
// ownerHelperVariable is set (TestPiDurableOrphanKeepsLock, TestPiDurableStdinEOF),
// and as the pid-guard helper when pidGuardHelperVariable is set
// (TestPiDurablePIDGuard).
func TestMain(m *testing.M) {
	if spec := os.Getenv(ownerHelperVariable); spec != "" {
		os.Exit(runOwnerHelper(spec))
	}
	if os.Getenv(pidGuardHelperVariable) != "" {
		os.Exit(runPIDGuardHelper())
	}
	os.Exit(m.Run())
}

// runPIDGuardHelper kills and ends the group of a Worker whose pid is 0. kill(-0)
// would signal this process's own group: the helper prints its verdicts only
// if it survived.
func runPIDGuardHelper() int {
	exited := make(chan struct{})
	close(exited)
	worker := &Worker{exited: exited}
	killed := worker.kill()
	ended := worker.endGroup()
	fmt.Printf("alive kill=%s endGroup=%s\n", killed, ended)
	return 0
}
