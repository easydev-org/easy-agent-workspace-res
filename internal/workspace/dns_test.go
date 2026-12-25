package workspace

import "testing"

func TestGuestDNSConfig(t *testing.T) {
	opt := Options{SearchDomains: []string{"sandbox.svc.cluster.local", "svc.cluster.local"}}
	w := &Workspace{opt: opt}
	got := w.guestDNSConfig()
	want := "nameserver 10.0.0.1\nsearch sandbox.svc.cluster.local svc.cluster.local\noptions ndots:5\n"
	if got != want {
		t.Fatalf("default dns config:\n got %q\nwant %q", got, want)
	}
	opt.DNS = []string{"172.18.0.10"}
	opt.SearchDomains = []string{"cluster.local"}
	w = &Workspace{opt: opt}
	got = w.guestDNSConfig()
	want = "nameserver 172.18.0.10\nsearch cluster.local\noptions ndots:5\n"
	if got != want {
		t.Fatalf("override dns config:\n got %q\nwant %q", got, want)
	}
	no := false
	w = &Workspace{opt: Options{Net: &no}}
	if w.netEnabled() {
		t.Fatal("net should be disabled")
	}
	w = &Workspace{opt: Options{}}
	if !w.netEnabled() {
		t.Fatal("net should be enabled by default")
	}
}
