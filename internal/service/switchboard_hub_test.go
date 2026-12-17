package service

import "testing"

// The delivery category never depends on the client version: an old, garbage or missing version is routed exactly
// like the current client. Only the Environment/pre token selects the pre- variants.
func TestResolveDispatchCategoryIgnoresVersion(t *testing.T) {
	h := &SwitchboardHub{}
	uas := []string{
		"Version/1.9.5 Build/179 OS/ios",
		"Version/0.0.1 Build/1 OS/android",
		"Version/not-a-version OS/ios",
		"Build/1 OS/ios",
		"",
	}
	for _, ua := range uas {
		for category, want := range map[string]string{
			"officialAccount": "officialAccount",
			"group-chat":      "group-chat",
			"chat-call":       "chat-call",
		} {
			if got := h.ResolveDispatchCategory(category, ua); got != want {
				t.Errorf("ResolveDispatchCategory(%q, %q) = %q, want %q", category, ua, got, want)
			}
		}
		if got := h.ResolveDispatchCategory("chat-call", ua+" Environment/pre"); got != "pre-chat-call" {
			t.Errorf("pre environment with %q: got %q, want pre-chat-call", ua, got)
		}
	}
}
