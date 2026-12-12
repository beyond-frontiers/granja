package implementation

import "testing"

// TestWorkspaceSourceProjectRelative pins the admission rule that TASK-008's
// check-source pinning reuses through ProjectRelative: the exported entry point
// answers exactly as projectRelative, and projectRelative keeps its behavior
// (backslashes count as separators, a path that cleans to an inside path is
// accepted, escapes, absolute paths, drive prefixes and NUL are refused).
func TestWorkspaceSourceProjectRelative(t *testing.T) {
	for _, tc := range []struct {
		value string
		want  bool
	}{
		{"go.mod", true},
		{"dir/check.sh", true},
		{".", true},
		{"", true},
		{"./a", true},
		{"a/../b", true},
		{`a\b`, true},
		{"a//b", true},
		{"a/", true},
		{":/check.sh", true},
		{"..", false},
		{"../x", false},
		{"a/../../x", false},
		{`..\x`, false},
		{"/etc/passwd", false},
		{`C:\x`, false},
		{"c:x", false},
		{"a\x00b", false},
	} {
		if got := ProjectRelative(tc.value); got != tc.want {
			t.Errorf("ProjectRelative(%q) = %v, want %v", tc.value, got, tc.want)
		}
		if got := projectRelative(tc.value); got != tc.want {
			t.Errorf("projectRelative(%q) = %v, want %v", tc.value, got, tc.want)
		}
	}
}
