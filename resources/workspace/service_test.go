package workspace

import (
	"encoding/base64"
	"encoding/json"
	"strconv"
	"strings"
	"testing"

	"github.com/easydev-org/easy-agent-core/arp"
)

func TestFakeServiceFlowAndLocalization(t *testing.T) {
	accts := arp.NewMemoryAccountStore()
	acct := "acc-test"
	accts.PutAccount(acct)
	_ = accts.PutResource(acct, arp.ResourceBinding{ResourceType: WorkspaceType, ResourceID: "ws-1", Role: "user"})
	svc := New(Options{Backend: NewFake()})
	srv := arp.NewLocalServer(svc.ARP(), arp.Options{AccountStore: accts}, nil)

	// manifest declares the single role, methods and events
	m := svc.ARP().Manifest()
	if len(m.ResourceTypes) != 1 || m.ResourceTypes[0].Type != WorkspaceType {
		t.Fatalf("manifest types: %+v", m.ResourceTypes)
	}
	if _, ok := m.ResourceTypes[0].Roles["user"]; !ok {
		t.Fatalf("missing role user: %+v", m.ResourceTypes[0].Roles)
	}
	if len(m.ResourceTypes[0].Events) == 0 || m.ResourceTypes[0].Events[0].EventType != "state_changed" {
		t.Fatalf("missing state_changed event: %+v", m.ResourceTypes[0].Events)
	}

	seq := 0
	call := func(method string, args any, lang string) arp.ResultPayload {
		t.Helper()
		seq++
		raw := []byte("{}")
		if args != nil {
			raw = mustJSON(t, args)
		}
		return srv.DispatchAccount(arp.Caller{}, "c-"+method+"-"+strconv.Itoa(seq), acct, WorkspaceType, "ws-1", method, raw, "", 0)
	}

	rp := call("create", nil, "zh")
	if !rp.OK || rp.Role != "user" {
		t.Fatalf("create: %+v", rp)
	}
	if rp := call("write_file", WriteFileArgs{Path: "notes/a.txt", Content: "hello 世界"}, "en"); !rp.OK {
		t.Fatalf("write_file: %+v", rp)
	}
	rp = call("read_file", ReadFileArgs{Path: "notes/a.txt"}, "en")
	if !rp.OK {
		t.Fatalf("read_file: %+v", rp)
	}
	var rr map[string]any
	mustUnmarshal(t, rp.Result, &rr)
	if got, _ := base64.StdEncoding.DecodeString(rr["content_base64"].(string)); string(got) != "hello 世界" {
		t.Fatalf("read back %q", got)
	}
	if rp := call("exec", ExecArgs{Cmd: "cat /workspace/notes/a.txt", TimeoutS: 5}, "en"); !rp.OK {
		t.Fatalf("exec: %+v %+v details=%+v", rp, rp.Error, rp.Error.Details)
	}
	if rp := call("list", PathArgs{Path: "/"}, "en"); !rp.OK {
		t.Fatalf("list: %+v", rp)
	}
	if rp := call("stat", PathArgs{Path: "notes/a.txt"}, "en"); !rp.OK {
		t.Fatalf("stat: %+v", rp)
	}
	if rp := call("freeze", nil, "en"); !rp.OK {
		t.Fatalf("freeze: %+v", rp)
	}
	rp = call("status", nil, "en")
	mustUnmarshal(t, rp.Result, &rr)
	if rr["state"] != "frozen" {
		t.Fatalf("state after freeze: %v", rr["state"])
	}
	if rp := call("resume", nil, "en"); !rp.OK {
		t.Fatalf("resume: %+v", rp)
	}
	if rp := call("snapshot", nil, "en"); !rp.OK {
		t.Fatalf("snapshot: %+v", rp)
	}
	// after a snapshot, the next call restores (fake: running again) and keeps files
	if rp := call("exec", ExecArgs{Cmd: "cat /workspace/notes/a.txt", TimeoutS: 5}, "en"); !rp.OK {
		t.Fatalf("exec after snapshot: %+v", rp)
	}

	// localized error (Dispatch has no per-call lang → English fallback; the
	// zh catalog entries are exercised by core's per-invoke lang field)
	rp = call("read_file", ReadFileArgs{Path: "missing.txt"}, "en")
	if rp.OK || rp.Error == nil || rp.Error.Message != "file not found: no such file: /missing.txt" {
		t.Fatalf("en error: ok=%v err=%#v", rp.OK, rp.Error)
	}
	// schema descriptions are localized through desc_zh
	sch := arp.LocalizeSchema(svc.ARP().Manifest().ResourceTypes[0].Methods[0].ParamsSchema, "zh")
	if sch == nil {
		t.Fatal("params schema missing")
	}
}

func TestLocalizedSchemaDescZh(t *testing.T) {
	svc := New(Options{Backend: NewFake()})
	var params map[string]any
	for _, m := range svc.ARP().Manifest().ResourceTypes[0].Methods {
		if m.MethodID == "exec" {
			params = m.ParamsSchema
		}
	}
	en := arp.LocalizeSchema(params, "en")
	zh := arp.LocalizeSchema(params, "zh")
	enJSON, _ := json.Marshal(en)
	zhJSON, _ := json.Marshal(zh)
	if string(enJSON) == string(zhJSON) || !strings.Contains(string(zhJSON), "要在 /workspace 中执行的 shell 命令") {
		t.Fatalf("zh schema not localized: %s", zhJSON)
	}
}

func TestRequiresAccountResource(t *testing.T) {
	svc := New(Options{Backend: NewFake()})
	srv := arp.NewLocalServer(svc.ARP(), arp.Options{AccountStore: arp.NewMemoryAccountStore()}, nil)
	// no account id → forbidden
	rp := srv.Dispatch(arp.Caller{}, "c1", WorkspaceType, "ws-x", "status", []byte("{}"), "", 0)
	if rp.OK || rp.Error == nil || rp.Error.Code != arp.ErrForbidden {
		t.Fatalf("expected forbidden without account, got %+v", rp)
	}
	// account that does not hold the resource → forbidden
	rp = srv.DispatchAccount(arp.Caller{}, "c2", "acc-empty", WorkspaceType, "ws-x", "status", []byte("{}"), "", 0)
	if rp.OK || rp.Error == nil || rp.Error.Code != arp.ErrForbidden {
		t.Fatalf("expected forbidden for account without resource, got %+v", rp)
	}
}

func mustJSON(t *testing.T, v any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func mustUnmarshal(t *testing.T, b []byte, v any) {
	t.Helper()
	if err := json.Unmarshal(b, v); err != nil {
		t.Fatal(err)
	}
}

// Account model: an account holds multiple resources; the provider resolves
// the role per (account_id, resource_type, resource_id).
func TestAccountModelAndSharedWorkspace(t *testing.T) {
	accts := arp.NewMemoryAccountStore()
	svc := New(Options{Backend: NewFake()})
	srv := arp.NewLocalServer(svc.ARP(), arp.Options{AccountStore: accts}, nil)
	// provision: empty account creates one; two accounts can hold ws-shared
	ra := srv.DispatchProvision(arp.ProvisionArgs{RequestID: "r1", ResourceType: WorkspaceType, ResourceID: "ws-shared", Role: "user"})
	rb := srv.DispatchProvision(arp.ProvisionArgs{RequestID: "r2", ResourceType: WorkspaceType, ResourceID: "ws-shared", Role: "user"})
	if !ra.OK || !rb.OK || ra.AccountID == "" || rb.AccountID == "" || ra.AccountID == rb.AccountID {
		t.Fatalf("provision: %+v %+v", ra, rb)
	}
	// a second workspace on account A
	r2 := srv.DispatchProvision(arp.ProvisionArgs{RequestID: "r3", AccountID: ra.AccountID, ResourceType: WorkspaceType, ResourceID: "ws-a2", Role: "user"})
	if !r2.OK || r2.AccountID != ra.AccountID {
		t.Fatalf("provision ws-a2: %+v", r2)
	}
	call := func(acct, rid, cid string) arp.ResultPayload {
		return srv.DispatchAccount(arp.Caller{}, cid, acct, WorkspaceType, rid, "create", []byte("{}"), "", 0)
	}
	if rp := call(ra.AccountID, "ws-shared", "c1"); !rp.OK {
		t.Fatalf("account A ws-shared: %+v", rp.Error)
	}
	if rp := call(rb.AccountID, "ws-shared", "c2"); !rp.OK {
		t.Fatalf("account B ws-shared: %+v", rp.Error)
	}
	if rp := call(ra.AccountID, "ws-a2", "c3"); !rp.OK {
		t.Fatalf("account A ws-a2: %+v", rp.Error)
	}
	// account B does not hold ws-a2
	if rp := call(rb.AccountID, "ws-a2", "c4"); rp.OK || rp.Error == nil || rp.Error.Code != arp.ErrForbidden {
		t.Fatalf("account B ws-a2 should be forbidden: %+v", rp)
	}
	// deprovision removes only from account A; account B keeps ws-shared, disk kept
	srv.DispatchDeprovision(arp.ProvisionArgs{AccountID: ra.AccountID, ResourceType: WorkspaceType, ResourceID: "ws-shared"})
	if rp := call(ra.AccountID, "ws-shared", "c5"); rp.OK || rp.Error == nil || rp.Error.Code != arp.ErrForbidden {
		t.Fatalf("account A ws-shared should be forbidden: %+v", rp)
	}
	if rp := call(rb.AccountID, "ws-shared", "c6"); !rp.OK {
		t.Fatalf("account B ws-shared should still work: %+v", rp.Error)
	}
	// events carry the accounts holding the workspace; disk/state preserved
	accts.PutResource(ra.AccountID, arp.ResourceBinding{ResourceType: WorkspaceType, ResourceID: "ws-shared", Role: "user"})
	if ids := accts.AccountsForResource(WorkspaceType, "ws-shared"); len(ids) != 2 {
		t.Fatalf("accounts holding ws-shared: %v", ids)
	}
}
