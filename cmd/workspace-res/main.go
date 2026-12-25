// workspace-res is the workspace resource service built on the ARP Go SDK.
// It connects only to NATS (JetStream) and the public file API; it never
// talks to the core HTTP or the agent DB.
//
// Backend: OpenVMM (one microVM per workspace id). Supported hosts:
//   - Linux x64/arm64   (KVM / MSHV)
//   - Windows x64/arm64 (WHP)
//   - macOS arm64       (Hypervisor.framework)
//
// The same binary also offers an in-memory "fake" backend for tests/UI work.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"time"

	"github.com/easydev-org/easy-agent-core/arp"
	wsres "github.com/easydev-org/easy-agent-workspace-res/resources/workspace"
	"github.com/nats-io/nats.go"
)

const serviceID = "workspace-res"

func main() {
	var (
		addr        = flag.String("addr", ":8090", "admin/debug HTTP listen address")
		natsURL     = flag.String("nats", envOr("NATS_URL", "nats://127.0.0.1:4222"), "NATS URL")
		filesURL    = flag.String("files-url", envOr("FILES_URL", "http://127.0.0.1:8080"), "public file service base URL")
		root        = flag.String("root", envOr("WORKSPACE_ROOT", defaultRoot()), "workspace data root")
		openvmm     = flag.String("openvmm", envOr("OPENVMM_BIN", "openvmm"), "path to the openvmm executable")
		kernel      = flag.String("kernel", envOr("WORKSPACE_KERNEL", ""), "guest kernel image (linux direct boot)")
		initrd      = flag.String("initrd", envOr("WORKSPACE_INITRD", ""), "guest initramfs (guestd + busybox)")
		hypervisor  = flag.String("hypervisor", envOr("OPENVMM_HYPERVISOR", ""), "force an OpenVMM hypervisor backend: kvm|mshv|whp|hvf (default: auto by host OS)")
		freezeIdle  = flag.Duration("freeze-idle", 70*time.Second, "pause VM after this idle period")
		snapIdle    = flag.Duration("snap-idle", 10*time.Minute, "snapshot the VM after this longer idle period (0 disables)")
		vcpu        = flag.Int64("vcpu-millis", 500, "CPU quota in millicores per VM (best effort via cpulimit)")
		mem         = flag.Int("mem-mib", 1024, "memory per VM in MiB")
		diskMB      = flag.Int("disk-mb", 16384, "persistent disk capacity per VM in MiB (default 16 GiB, sparse raw ext4: host only pays for written blocks)")
		baseRoot    = flag.String("base-root", envOr("WORKSPACE_BASE_ROOT", ""), "prepared raw ext4 distro root disk (systemd as PID 1, guestd as a systemd service) cloned per workspace; enables systemd mode")
		rootFS      = flag.String("rootfs", envOr("WORKSPACE_ROOTFS", ""), "directory with a full Linux root filesystem (e.g. debootstrap output) packed into a per-workspace root disk (systemd mode); needs mke2fs on the host")
		rootSizeMB  = flag.Int("root-size-mb", 2048, "root disk capacity in MiB for -rootfs mode")
		uiDir       = flag.String("ui-dir", envOr("WORKSPACE_UI_DIR", ""), "directory of the UI bundle (served at /res-ui/workspace-res/0.0.1/)")
		backend     = flag.String("backend", "openvmm", "workspace backend: openvmm | fake")
		guestDNS    = flag.String("guest-dns", envOr("WORKSPACE_GUEST_DNS", ""), "comma-separated DNS server(s) written to the guest /etc/resolv.conf (default: 10.0.0.1 = Consomme gateway -> host resolver)")
		guestSearch = flag.String("guest-search", envOr("WORKSPACE_GUEST_SEARCH", ""), "comma-separated DNS search domains for the guest (default: copy the host /etc/resolv.conf search list)")
	)
	flag.Parse()

	// Lifetime: if started by the launcher, die (with the whole process group)
	// when the launcher exits.
	arp.WatchParentDeath()

	var be wsres.Backend
	var openvmmBE *wsres.OpenVMM
	switch strings.ToLower(*backend) {
	case "fake":
		be = wsres.NewFake()
	default:
		if err := wsres.Supported(); err != nil {
			slog.Error("workspace backend unsupported on this host", "os", runtime.GOOS, "arch", runtime.GOARCH, "err", err)
			os.Exit(1)
		}
		if *kernel == "" || *initrd == "" {
			slog.Warn("workspace kernel/initrd not configured; workspace VMs cannot boot until -kernel/-initrd (or WORKSPACE_KERNEL/WORKSPACE_INITRD) are set",
				"kernel", *kernel, "initrd", *initrd)
		}
		openvmmBE = wsres.NewOpenVMM(wsres.OpenVMMOptions{
			Root: *root, OpenVMM: *openvmm, KernelPath: *kernel, InitrdPath: *initrd,
			DiskSizeMB: *diskMB, VCPU: *vcpu, MemMiB: *mem,
			FreezeIdle: *freezeIdle, SnapIdle: *snapIdle, Hypervisor: *hypervisor,
			DNS: splitCSV(*guestDNS), SearchDomains: splitCSV(*guestSearch),
			RootFS: *rootFS, BaseDisk: *baseRoot, RootSizeMB: *rootSizeMB,
		})
		be = openvmmBE
	}
	svc := wsres.New(wsres.Options{Backend: be, Files: arp.NewFileClient(*filesURL)})
	nc, err := nats.Connect(*natsURL, nats.Name("arp:"+wsres.ServiceID))
	if err != nil {
		slog.Error("nats connect", "err", err)
		os.Exit(1)
	}
	srv := arp.NewServer(svc.ARP(), arp.Options{NATSConn: nc, FilesURL: *filesURL})
	svc.SetNotifier(func(ctx context.Context, rt, rid, evType string, payload any) error {
		return srv.NotifyEvent(ctx, rt, rid, evType, payload)
	})

	mux := http.NewServeMux()
	if *uiDir != "" {
		fs := http.FileServer(http.Dir(*uiDir))
		mux.Handle("/res-ui/"+serviceID+"/0.0.1/", http.StripPrefix("/res-ui/"+serviceID+"/0.0.1/", fs))
		mux.Handle("/res-ui/"+serviceID+"/", http.StripPrefix("/res-ui/"+serviceID+"/", fs))
		mux.Handle("/ui/", http.StripPrefix("/ui/", fs))
	}
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, 200, map[string]any{"ok": true, "service": serviceID, "backend": *backend, "os": runtime.GOOS, "arch": runtime.GOARCH})
	})
	mux.HandleFunc("/v1/workspaces", func(w http.ResponseWriter, r *http.Request) {
		// Best-effort listing is only meaningful for the fake backend; the
		// OpenVMM backend exposes per-workspace status via ARP.
		writeJSON(w, 200, []any{})
	})
	go func() {
		slog.Info("workspace-res admin listening", "addr", *addr)
		if err := http.ListenAndServe(*addr, mux); err != nil {
			slog.Error("admin listen", "err", err)
		}
	}()

	// Close VMs cleanly on SIGINT/SIGTERM (disks/snapshots are kept).
	go func() {
		sig := make(chan os.Signal, 1)
		signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
		<-sig
		if openvmmBE != nil {
			openvmmBE.CloseAll()
		}
		os.Exit(0)
	}()

	slog.Info("workspace-res starting", "nats", *natsURL, "files", *filesURL, "backend", *backend,
		"openvmm", *openvmm, "root", *root)
	if err := srv.Run(context.Background()); err != nil {
		slog.Error("arp run", "err", err)
		os.Exit(1)
	}
}

func defaultRoot() string {
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		return "./workspaces"
	}
	return filepath.Join(home, ".easy-agent", "workspaces")
}

func splitCSV(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func envOr(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

var _ = wsres.File{}
var _ = wsres.Status{}
