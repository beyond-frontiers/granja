package connectortest

import (
	"fmt"
	"testing"
)

// A fault case whose hook the harness does not supply is skipped by name, never
// passed; core cases need no hook; the fake supplies every hook.
func TestDispatchConnectorContractMissingHooks(t *testing.T) {
	core, fault := 0, 0
	for _, group := range contractGroups {
		for _, c := range group.cases {
			missing := missingHooks(Faults{}, c.needs)
			if group.name == "core" {
				core++
				if len(c.needs) != 0 {
					t.Errorf("core case %s needs hooks %v", c.name, c.needs)
				}
				continue
			}
			fault++
			if len(c.needs) == 0 || fmt.Sprint(missing) != fmt.Sprint(c.needs) {
				t.Errorf("fault case %s: missing %v with no hooks, want its needs %v (non-empty)", c.name, missing, c.needs)
			}
			if missing := missingHooks(FakeHarness(t).Faults, c.needs); len(missing) != 0 {
				t.Errorf("the fake harness lacks hooks %v for %s", missing, c.name)
			}
		}
	}
	if core == 0 || fault == 0 {
		t.Fatalf("%d core and %d fault cases", core, fault)
	}
	if got := skipReason([]string{"HoldStart", "Vanish"}); got != "fault hooks not supplied by the harness: HoldStart, Vanish" {
		t.Fatalf("skip reason %q", got)
	}
}
