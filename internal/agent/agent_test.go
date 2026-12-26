package agent

import (
	"crypto/ed25519"
	"crypto/x509"
	"encoding/base64"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func write(t *testing.T, name, data string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(p, []byte(data), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestLoad(t *testing.T) {
	tok := write(t, "token", "secret\n")
	c, err := Load(write(t, "a.yaml", `
name: node1
advertise: 10.0.0.3:4650
servers: [10.0.0.3:4650]
server: true
tokenFile: `+tok+`
runtimes: [exec, containerd]
requireEmptyCgroup: true
reportSecretVersions: true
tuning: {raftEvents: true, decisionEvents: true, audit: true}
disk: 4096
iops: 150
recoveryOnly: true
pressure: {cpu: 80, memory: 10, io: 20, disk: 90}
labels: {zone: a}
`))
	if err != nil {
		t.Fatal(err)
	}
	if c.Token != "secret" || c.IP != "10.0.0.3" || c.Bind != ":4650" || c.DNS.Listen != "127.0.0.1:5354" || c.Labels["zone"] != "a" {
		t.Fatalf("%+v", c)
	}
	if c.Tuning == nil || !c.Tuning.RaftEvents || !c.Tuning.DecisionEvents || !c.Tuning.Audit {
		t.Fatal("missing event settings")
	}
	if c.Disk != 4096 || c.IOPS != 150 {
		t.Fatal(c.Disk, c.IOPS)
	}
	if !c.RecoveryOnly {
		t.Fatal("missing recovery reservation")
	}
	if len(c.Pressure) != 4 || c.Pressure["disk"] != 90 {
		t.Fatal(c.Pressure)
	}
	if !c.ReportSecretVersions {
		t.Fatal("missing task Secret reporting")
	}
	if !c.RequireEmptyCgroup {
		t.Fatal("missing cgroup startup check")
	}
	for _, good := range []string{"off", "/nothing", "/srv.slice/nothing"} {
		if _, err := Load(write(t, "c.yaml", "advertise: a:1\nservers: [a:1]\ntoken: x\ncgroup: "+good)); err != nil {
			t.Errorf("cgroup %s: %v", good, err)
		}
	}
	if c, err := Load(write(t, "g.yaml", "advertise: a:1\nservers: [a:1]\ntoken: x\ngc: {every: 30m, images: off}")); err != nil {
		t.Error(err)
	} else if e, _ := gcAge(c.GC.Every); e != 30*time.Minute {
		t.Errorf("gc.every %v", e)
	} else if i, _ := gcAge(c.GC.Images); i >= 0 {
		t.Errorf("gc.images off is %v", i)
	} else if f, _ := gcAge(c.GC.Files); f != 0 {
		t.Errorf("gc.files unset is %v, want the default (0)", f)
	}

	for _, bad := range []struct{ yaml, want string }{
		{`{"advertise":"a:1","servers":["a:1"]}`, "token"},
		{`{"advertise":"a:1","servers":["a:1"],"token":"x","etcd":{"listen":":2379"}}`, "needs server"},
		{`{"servers":["a:1"],"token":"x"}`, "advertise"},
		{"advertise: a:1\nservers: [a:1]\ntoken: x\ntypo: 1", "unknown field"},
		{"advertise: a:1\nservers: [a:1]\ntoken: x\nruntimes: [docker]", "docker"},
		{"name: Bad_Name\nadvertise: a:1\nservers: [a:1]\ntoken: x", "name"},
		{"advertise: a:1\nservers: [a:1]\ntoken: x\ncgroup: nothing", "cgroup"},
		{"advertise: a:1\nservers: [a:1]\ntoken: x\ncgroup: /a/../b", "cgroup"},
		{"advertise: a:1\nservers: [a:1]\ntoken: x\ncgroup: /", "cgroup"},
		{"advertise: a:1\nservers: [a:1]\ntoken: x\ncgroup: off\nrequireEmptyCgroup: true", "requireEmptyCgroup"},
		{"advertise: a:1\nservers: [a:1]\ntoken: x\ndisk: -1", "disk"},
		{"advertise: a:1\nservers: [a:1]\ntoken: x\niops: -1", "iops"},
		{"advertise: a:1\nservers: [a:1]\ntoken: x\npressure: {cpu: 0}", "pressure.cpu"},
		{"advertise: a:1\nservers: [a:1]\ntoken: x\npressure: {disk: 101}", "pressure.disk"},
		{"advertise: a:1\nservers: [a:1]\ntoken: x\npressure: {other: 1}", "pressure.other"},
		{"advertise: a:1\nservers: [a:1]\ntoken: x\ngc: {files: soon}", "gc.files"},
		{"advertise: a:1\nservers: [a:1]\ntoken: x\ngc: {every: 0s}", "gc.every"},
	} {
		if _, err := Load(write(t, "b.yaml", bad.yaml)); err == nil || !strings.Contains(err.Error(), bad.want) {
			t.Errorf("%s: %v, want %q", bad.yaml, err, bad.want)
		}
	}
}

func TestFreshDNSConfig(t *testing.T) {
	const base = "name: n1\nadvertise: n1:1\nservers: [n1:1]\ntoken: x\n"
	c, err := Parse([]byte(base + "dns: {listen: ':5354', requireFresh: true}"))
	if err != nil || !c.DNS.RequireFresh {
		t.Fatal(err)
	}
	for _, bad := range []string{"dns: {listen: 'off', requireFresh: true}", "ingress: {requireFresh: true}"} {
		if _, err := Parse([]byte(base + bad)); err == nil || !strings.Contains(err.Error(), "requireFresh") {
			t.Fatal(bad, err)
		}
	}
}

func TestSingleRoleConfig(t *testing.T) {
	const base = "name: n1\nadvertise: n1:1\nservers: [n1:1]\ntoken: x\n"
	c, err := Parse([]byte(base + "dns: {listen: ':5354', singleRoles: [primary.pg, leader.queue]}"))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(c.DNS.SingleRoles, ",") != "primary.pg,leader.queue" {
		t.Fatal("lost roles")
	}
	for _, bad := range []string{
		"ingress: {singleRoles: [primary.pg]}", "dns: {listen: 'off', singleRoles: [primary.pg]}",
		"dns: {listen: ':5354', singleRoles: [primary.pg, primary.pg]}",
		"dns: {listen: ':5354', singleRoles: [primary.pg.nothing]}",
		"dns: {listen: ':5354', singleRoles: [primary.node]}",
		"dns: {listen: ':5354', singleRoles: [primary]}",
		"dns: {listen: ':5354', singleRoles: [Bad.pg]}",
	} {
		if _, err := Parse([]byte(base + bad)); err == nil || !strings.Contains(err.Error(), "singleRoles") {
			t.Errorf("%s: %v", bad, err)
		}
	}
}

func TestNamespaces(t *testing.T) {
	const base = "name: node1\nadvertise: a:1\nservers: [a:1]\ntoken: x\ntls: {ca: ca, cert: cert, key: key}\n"
	const policy = "namespaces:\n  blue: {services: [web, api], maxReplicas: 4, maxCPU: 500, maxMemory: 256, maxDisk: 8192, maxIOPS: 5000, scalers: [oncall], deployers: [release]}\n"
	valid := base + "server: true\n" + policy
	c, err := Parse([]byte(valid))
	if err != nil || c.Namespaces["blue"].MaxReplicas != 4 || c.Namespaces["blue"].MaxIOPS != 5000 || len(c.Namespaces["blue"].Deployers) != 1 {
		t.Fatal(err)
	}
	if _, err := Parse([]byte(strings.Replace(valid, "release", "Bad", 1))); err == nil {
		t.Fatal("accepted invalid deployer")
	}
	for _, bad := range []string{base + policy, valid + "  red: {services: [web], maxReplicas: 3}\n", strings.Replace(valid, "4", "0", 1), strings.Replace(valid, "maxCPU: 500", "maxCPU: -1", 1), strings.Replace(valid, "oncall", "Bad", 1), strings.Replace(valid, "cert: cert", "plain: true, cert: cert", 1)} {
		if _, err := Parse([]byte(bad)); err == nil {
			t.Fatal("accepted invalid namespace")
		}
	}
}

func TestOperatorRolesFile(t *testing.T) {
	const base = "name: node1\nadvertise: a:1\nservers: [a:1]\ntoken: x\nserver: true\ntls: {ca: ca, cert: cert, key: key}\noperatorRolesFile: "
	path := write(t, "roles", "role ops read/status\n")
	if c, err := Parse([]byte(base + path)); err != nil || c.OperatorRolesFile != path {
		t.Fatal(err)
	}
	for _, bad := range []string{base + path + ".missing", base + write(t, "invalid", "role ops admin"), strings.Replace(base, "server: true", "server: false", 1) + path, strings.Replace(base, "cert: cert", "plain: true, cert: cert", 1) + path} {
		if _, err := Parse([]byte(bad)); err == nil {
			t.Fatal("accepted invalid operator roles")
		}
	}
}

func TestStageSigner(t *testing.T) {
	pub, _, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKIXPublicKey(pub)
	if err != nil {
		t.Fatal(err)
	}
	key := base64.StdEncoding.EncodeToString(der)
	const base = "name: node1\nadvertise: a:1\nservers: [a:1]\ntoken: x\nserver: true\ntls: {ca: ca, cert: cert, key: key}\n"
	valid := base + "stageSigner: {publicKey: '" + key + "'}\n"
	if c, err := Parse([]byte(valid)); err != nil || c.StageSigner == nil || c.StageSigner.PublicKey != key {
		t.Fatal(err)
	}
	for _, bad := range []string{base + "stageSigner: {}", strings.Replace(valid, key, "bad", 1), strings.Replace(valid, "server: true", "server: false", 1), strings.Replace(valid, "cert: cert", "plain: true, cert: cert", 1)} {
		if _, err := Parse([]byte(bad)); err == nil {
			t.Fatal("invalid stage signer accepted")
		}
	}
}
func TestBackupConfig(t *testing.T) {
	base := "name: node1\nadvertise: a:1\nservers: [a:1]\ntoken: x\n"
	digest := "backupTokenSHA256: " + strings.Repeat("ab", 32) + "\n"
	tls := "tls: {ca: ca, cert: cert, key: key}\n"
	path := write(t, "grants", strings.Repeat("cd", 32)+" 2099-01-01T00:00:00Z\n")
	live := "backupKeysFile: " + path + "\n"
	if c, err := Parse([]byte(base + tls + "server: true\n" + live)); err != nil || c.BackupKeysFile != path {
		t.Fatal(err)
	}
	for _, bad := range []string{
		base + tls + live, base + tls + "server: true\n" + live + digest, base + tls + "server: true\nbackupKeysFile: " + path + ".missing", base + "server: true\n" + live,
		base + digest + tls,
		base + digest + "server: true",
		base + digest + "server: true\ntls: {ca: ca, cert: cert, key: key, plain: true}",
		base + tls + "server: true\nbackupTokenSHA256: invalid",
		base + "tokenFile: " + write(t, "backup", "backup-v1."+strings.Repeat("ab", 32)),
	} {
		if _, err := Parse([]byte(bad)); err == nil || !strings.Contains(err.Error(), "backup") {
			t.Fatal("unsafe configuration not rejected by backup validation")
		}
	}
}

// The config zgap deploys must load once its vars are filled.
func TestDeployConfig(t *testing.T) {
	b, err := os.ReadFile("../../deploy/agent.yaml")
	if err != nil {
		t.Fatal(err)
	}
	tok := write(t, "token", "x")
	// zgap.yaml's defaults, then an SSD and exec only.
	for i, etcd := range []string{"null", `{"users":"etcd-users"}`} {
		data, runtimes, tls, backup := "/var/lib/nothing", "[]", "null", ""
		if i == 1 {
			backup = strings.Repeat("ab", 32)
			data, runtimes = "/srv/ssd/nothing", `["exec"]`
			tls = `{"ca":"/etc/nothing/tls/ca.pem","cert":"/etc/nothing/tls/cert.pem","key":"/etc/nothing/tls/key.pem"}`
		}
		r := strings.NewReplacer("${BACKUP_TOKEN_SHA256}", backup, "${WORKERS_FILE}", "", "${WORKER_KEYS_FILE}", "",
			"${BACKUP_KEYS_FILE}", "",
			"${NAME}", "node1", "${ADVERTISE}", "10.0.0.3:4650",
			"${SERVERS}", `["10.0.0.3:4650"]`, "${SERVER}", "true", "${VOLUMES}", `{"data":"/srv"}`, "${INGRESS}", ":8080",
			"${LABELS}", `{"zone":"a"}`, "${ETCD}", etcd, "${DATA_DIR}", data, "${RUNTIMES}", runtimes, "${TLS}", tls, "/etc/nothing/token", tok)
		c, err := Load(write(t, "agent.yaml", r.Replace(string(b))))
		if err != nil {
			t.Fatal(err)
		}
		if !c.Server || c.BackupTokenSHA256 != backup || c.Ingress == nil || c.Volumes["data"] != "/srv" || c.Labels["zone"] != "a" {
			t.Fatalf("%+v", c)
		}
		if c.DataDir != data || len(c.Runtimes) != i || i == 1 && c.Runtimes[0] != "exec" {
			t.Fatalf("dataDir %q, runtimes %v", c.DataDir, c.Runtimes)
		}
		if (c.TLS != nil) != (i == 1) || c.TLS != nil && (c.TLS.Key != "/etc/nothing/tls/key.pem" || c.TLS.Plain) {
			t.Fatalf("tls %s: %+v", tls, c.TLS)
		}
		if (c.Etcd != nil) != (etcd != "null") || c.Etcd != nil && c.Etcd.Users != "etcd-users" {
			t.Fatalf("etcd %s: %+v", etcd, c.Etcd)
		}
	}
}
