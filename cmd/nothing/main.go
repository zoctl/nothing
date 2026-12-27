// Command nothing is a cluster scheduler in one binary: run it as
// `nothing agent` on every node, and use the rest of its commands to
// apply YAML and look at the cluster.
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"
	"unicode"

	"go.yaml.in/yaml/v3"

	"github.com/zoctl/nothing/internal/agent"
	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/node"
	"github.com/zoctl/nothing/internal/server"
	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/web"
)

var version = "dev"

const usage = `nothing: one binary that runs services, jobs and workflows across a cluster.

  nothing agent [-config FILE] [-part control|supervisor]   run this node's agent
  nothing agent -part supervisor -slots DIR [-slot-notify] [-config FILE]  start a pinned Linux supervisor
  nothing agent -part supervisor -handoff SERVICE[,SERVICE...] [-fallback] [-config FILE]  allow planned Linux handoff
  nothing agent -part supervisor -rescue SERVICE [-config FILE]  allow one Linux supervisor crash
  nothing apply [-n NAMESPACE] [-dry] -f FILE|DIR|-...  create or change what the YAML describes
  nothing check -f FILE|DIR|-...         check YAML without a cluster
  nothing get [KIND [NAME]] [-n NAMESPACE] [-l a=b] [-o yaml|json] [-w]
                                         every kind when there's no KIND
  nothing edit [-dry] KIND NAME          edit live YAML (also KIND/NAME)
  nothing delete KIND NAME | -f FILE...  delete objects
  nothing delete KIND -l a=b             delete every object of the kind with the labels
  nothing rollback KIND NAME [-to GEN [-uid U -version V]]   restore an earlier spec
  nothing promote ROUTE -version V -weight W   approve one ready canary step
  nothing canary check [-o json] ROUTE/UID/GENERATION   confirm one staged Route promotion
  nothing admin mint -n NAMESPACE [-ttl 5m] NAME  administer workloads in one namespace
  nothing promoter mint -route ROUTE -version V -weight W [-ttl 5m] NAME   delegate that promotion
  nothing promoter mint -rollback KIND/NAME/UID/VERSION/GEN [-ttl 5m] NAME   delegate one Service or Route restore
  nothing promoter mint -run workflow/NAME/UID/VERSION [-ttl 5m] NAME   delegate one Workflow start
  nothing promoter mint -scale NS/SERVICE/UID/VERSION/REPLICAS [-ttl 5m] NAME  delegate one scale
  nothing promoter mint -deploy NS/SERVICE/UID/VERSION/SHA256 [-ttl 5m] NAME  delegate one manifest
  nothing deploy -f FILE NS/SERVICE/UID/VERSION/SHA256  update one namespaced Service
  nothing promoter mint -stage DIGEST [-ttl 5m] NAME  delegate one reviewed signed stage action
  nothing scale NS/SERVICE/UID/VERSION/REPLICAS   change only a reviewed Service count
  nothing preempt SERVICE INSTANCE [-approve PLAN]   check or request one low-priority stop
  nothing guard -generation GEN SERVICE   watch a rollout and roll back on timeout
  nothing recommend [[-interval 30s] [-count 20] | -history FILE] [-o json] SERVICE   size from live or saved readings
  nothing autoscale [--min N] --max N [--target PCT] [--sample 5s] [--stabilize 2m]
                    [--max-growth N] [--scale-down-delay D] [--scheduled-min 'N=CRON']
                    [--metrics FILE --per-replica NAME=N|--threshold NAME=N]
                    [--interval D [--scale-down-window D]] [--pool-cost | --apply] SERVICE
                                         preview or apply checked scaling decisions
  nothing logs [-n LINES] [-f] [-a] [-run R] [INSTANCE|REGEXP]
                                         one instance's log, or every live instance's
                                         whose name matches (all with none), each line
                                         after its name; -n the last lines, -f follows
  nothing top [-d 2s] [-n N] [-s cpu|mem|name|node|restarts] [-a] [-node NODE]
                                         every node's CPU, memory and load, and its
                                         instances' use, refreshed like htop (tab
                                         hops between them, j k scroll, q quits)
  nothing web -socket PATH -origin URL [-metrics URL] [-audit]
              [(-git-repo PATH | -git-remote URL -git-branch NAME) -git-dir DIR -git-set NAME
               [-git-values] [-git-github OWNER/REPO:BASE [-git-pr-socket PATH]]]
              [` + monitorUsage + `]
                                         private browser UI
  ` + artifactUsage + `
                                         verified files in a private local store
  ` + receiveUsage + `
                                         Git post-receive on stdin; needs NOTHING_ADDR
                                         and NOTHING_RUN_TOKEN, not NOTHING_TOKEN
  ` + hookMintUsage + `
  ` + hookUsage + `
                                         signed GitHub events; needs NOTHING_ADDR,
                                         NOTHING_HOOK_SECRET and NOTHING_RUN_TOKEN
                                         (NOTHING_PREVIEW_TOKEN instead for preview)
                                         instead of agent config or NOTHING_TOKEN
  ` + commitStatusUsage + `
                                         preview a GitHub commit status from one Run on stdin
  ` + stageUsage + `
                                         review or approve a build candidate and its canary
  ` + previewUsage + `
                                         plan a temporary PR Service and Route; approval creates them
  ` + closePreviewUsage + `
                                         remove one preview early using its creation receipt
  nothing ui [-d 2s] [KIND [FILTER]]     a live view to move around in, like k9s: lists
                                         that change with the cluster, Enter goes in,
                                         d describes, l logs, ctrl-d deletes, ? for keys
  nothing run [-i KEY=VALUE]... [-k KEY] [-p PRIORITY] [-f] WORKFLOW
                                         start a workflow's run with its inputs; -k
                                         comes to the run going with the key, -p goes
                                         ahead in a queue, -f follows its logs and
                                         fails when it does
  nothing run WORKFLOW -uid U -version V   start once with reviewed defaults, without cancelling other runs
  nothing run SCHEDULE                   run a schedule's job (or workflow) now
  nothing cancel RUN | cancel job JOB    stop a run, or a job's tries, keeping logs
  nothing approve RUN JOB                let a job that waits for an approval go on
  nothing rerun [-failed] [-f] RUN       the run again as a new one; -failed keeps
                                         the jobs that succeeded
  nothing secret check [-o json] NAME/VERSION   compare task launches with a Secret version
  nothing secret reveal NAME             a secret's values
  nothing secret set NAME KEY < FILE     one value from stdin, the others kept; the
                                         secret is made when there's none
  nothing node drain|cordon|uncordon NODE
  nothing node gc [-dry] [-older 24h] NODE
                                         the node's gc now: images it pulled that no
                                         run used lately, finished instances' files
                                         but their logs; -older for another age
  nothing events [--since 1h] [--object KIND/NAME] [-o json]  recent changes
  nothing audit [--since INDEX]  export committed mutations as JSON
  nothing auth service-account mint -roles FILE (-allow READ | -deploy SCOPE) [-ttl 5m] sa-NAME
  nothing auth can-i ACTION RESOURCE     check bearer permissions over HTTPS without running the operation
  nothing observer mint [-ttl 15m] [-allow READ,...] NAME  delegate monitoring, events, upgrade, canary or Secret rotation checks
  nothing worker credential -dir NEW [-ttl 24h] [-run NAME/UID] NAME  make a worker token and server record offline
  nothing worker enroll -dir NEW [-ttl 24h] [-run NAME/UID] IP  make a fresh workerNetwork identity offline
  ` + workerProvisionUsage + `
  nothing worker retire -key worker.key -keys worker.keys -out NEW  prepare a new policy offline without the matching one-run key
  nothing drift -dir DIR -set NAME [-repo PATH] [-approve COMMIT]  check Git state
  ` + syncUsage + `
  ` + repositoryUsage + `
                                         report or reconcile a Git set over HTTPS
  ` + prUsage + `
                                         review GitHub branch tips and open a draft pull request
  ` + fleetUsage + `
  nothing upgrade status [-target VERSION [-node NAME ...]] [-o json]   show versions or check a target
  nothing doctor [--canaries] [--failure-domain LABEL] [-o json]
                 [--role-count ROLE.SERVICE=N ...]
                 [` + roleUsage + `]
                 [` + monitorUsage + `]
                                         check cluster health, exit 1 on findings or read failure
  nothing capacity [-o json]             show node reservations and capacity
  nothing why-pending [-o json]          list placement and startup waits
  nothing explain service|job|instance NAME [-o json]  inspect placement or assignment
  nothing dependencies service NAME [-o json]  list referenced inputs and incoming routes
  nothing dns-check [-authority IP:PORT] -resolver IP:PORT ... [-expect IP ...] NAME  compare DNS answers
  nothing resilience [--lose NODE,... | --all-pairs | --lose-domain LABEL=VALUE]
                     [--fail] [--require-quorum] [--minimum-spare N%]
                     [--minimum-spare-disk N%] [--minimum-spare-iops N%]  simulate node losses
  nothing raft                           Raft status of the server answering
  nothing raft add|remove HOST:PORT      add a server to Raft or take one out
  nothing snapshot save|verify|restore   save, verify or export the store
  nothing snapshot credential            create a checkpoint export credential
  nothing snapshot backup|status         run verified backups or check their age offline
  nothing snapshot drill|recover         test recovery or prepare new voters offline
  nothing token                          print a new random cluster token
  nothing token -scrape                  print NOTHING_TOKEN's scrape token, which reads only /v1/metrics and /v1/targets
  nothing token -run WORKFLOW            print NOTHING_TOKEN's run token for WORKFLOW, which only starts its runs
  nothing cert ca|request|sign|issue|renew|check   cluster CA and node certificates
  nothing version

Kinds: services, jobs, workflows, runs, schedules, routes, secrets,
configs, pools, repositories, nodes, instances (singular and short forms
work: svc, inst, wf).

The commands find the cluster on their own on any machine with an agent:
the servers, CA and token in its config (/etc/nothing/agent.yaml, or
NOTHING_CONFIG), the token only when this user can read it. NOTHING_ADDR
(comma-separated URLs), NOTHING_TOKEN and NOTHING_CACERT override them.
`

func main() {
	// The agent's containerd runs name this binary as their runc (node.Runc).
	if filepath.Base(os.Args[0]) == "runc" {
		err := node.Runc(os.Args[1:])
		fmt.Fprintln(os.Stderr, "nothing runc:", err)
		os.Exit(1)
	}
	if len(os.Args) < 2 {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := dispatch(ctx, os.Stdout, os.Args[1], os.Args[2:]); err != nil {
		fmt.Fprintln(os.Stderr, "nothing:", err)
		var ae *api.Error
		if errors.As(err, &ae) && ae.Status == http.StatusUnauthorized && os.Getenv("NOTHING_TOKEN") == "" {
			fmt.Fprintln(os.Stderr, "nothing: set NOTHING_TOKEN, or run where the agent's token file is readable")
		}
		os.Exit(1)
	}
}

type stringFlags []string
type files = stringFlags

func (f *stringFlags) String() string     { return strings.Join(*f, ",") }
func (f *stringFlags) Set(v string) error { *f = append(*f, v); return nil }

func parse(fs *flag.FlagSet, args []string) []string {
	// Flags may come after the arguments too.
	var rest []string
	for {
		fs.Parse(args)
		if fs.NArg() == 0 {
			return rest
		}
		rest = append(rest, fs.Arg(0))
		args = fs.Args()[1:]
	}
}

func dispatch(ctx context.Context, out io.Writer, cmd string, args []string) error {
	switch cmd {
	case "agent":
		fs := flag.NewFlagSet("agent", flag.ExitOnError)
		path := fs.String("config", "/etc/nothing/agent.yaml", "agent config file")
		part := fs.String("part", "", "control or supervisor (default: both)")
		slots := fs.String("slots", "", "private Linux supervisor slot directory")
		notify := fs.Bool("slot-notify", false, "notify systemd when slot startup checks pass")
		trial := fs.String("trial", "", "internal: confirm a one-shot supervisor trial")
		handoff := fs.String("handoff", "", "comma-separated Services eligible for planned supervisor handoff")
		fallback := fs.Bool("fallback", false, "keep the previous Linux supervisor until uncordon")
		guarded := fs.Bool("fallback-child", false, "internal: guarded handoff process")
		rescue := fs.String("rescue", "", "keep a Linux parent for one Service")
		child := fs.Bool("rescue-child", false, "internal: supervised rescue process")
		inherit := fs.String("inherit", "", "internal: inherited supervisor descriptors")
		fs.Parse(args)
		if fs.NArg() != 0 {
			return errors.New("agent takes flags only")
		}
		var slotFlags int
		var transferring, inheriting, rescuing bool
		fs.Visit(func(f *flag.Flag) {
			rescuing = rescuing || f.Name == "rescue" || f.Name == "rescue-child"
			transferring = transferring || f.Name == "handoff" || f.Name == "fallback" || f.Name == "fallback-child"
			inheriting = inheriting || f.Name == "inherit"
			if f.Name == "slots" || f.Name == "trial" {
				slotFlags++
			}
		})
		if *notify && slotFlags == 0 {
			return errors.New("-slot-notify requires -slots DIR")
		}
		if rescuing {
			if *part != "supervisor" || transferring || inheriting || slotFlags != 0 || spec.ValidName(*rescue, 50) != nil {
				return errors.New("use -rescue SERVICE only with -part supervisor and without handoff, slots or trial")
			}
			return agent.RunRescue(ctx, *path, version, *rescue, *child)
		}
		if transferring || inheriting {
			if *part != "supervisor" || slotFlags != 0 || !node.ValidHandoffServices(*handoff) || inheriting && *inherit == "" || *guarded && !*fallback || *fallback && inheriting && !*guarded {
				return errors.New("use -handoff SERVICE[,SERVICE...] only with -part supervisor and without slots or trial")
			}
			if *fallback {
				return agent.RunFallback(ctx, *path, version, *handoff, *inherit, *guarded)
			}
			return agent.RunHandoff(ctx, *path, version, *handoff, *inherit)
		}
		if slotFlags != 0 {
			if *part != "supervisor" || slotFlags != 1 || (*slots == "" && *trial == "") {
				return errors.New("use -slots DIR only with -part supervisor and without -trial")
			}
			if *slots != "" {
				return agent.LaunchSupervisor(*slots, *path, *notify)
			}
			return agent.RunTrial(ctx, *trial, *path, version, *notify)
		}
		cfg, err := agent.Load(*path)
		if err != nil {
			return err
		}
		cfg.RunGitController = runGitController
		cfg.RunAutoscalers = runAutoscalers
		return agent.RunPart(ctx, cfg, version, *part)
	case "preempt":
		return preemptCmd(ctx, out, args, bearerClient)
	case "admin":
		return mintAdmin(out, args)
	case "promoter":
		return mintPromoter(ctx, out, args)
	case "deploy":
		c, err := bearerClient("deploy")
		if err != nil {
			return err
		}
		return deployService(ctx, out, c, args)
	case "scale":
		c, err := bearerClient("scale")
		if err != nil {
			return err
		}
		return scaleService(ctx, out, c, args)
	case "promote":
		c, err := bearerClient("promote")
		if err != nil {
			return err
		}
		return promote(ctx, out, c, args)
	case "apply":
		fs := flag.NewFlagSet("apply", flag.ExitOnError)
		var fl files
		fs.Var(&fl, "f", "YAML file, directory or - (repeatable)")
		dry := fs.Bool("dry", false, "only say what would change")
		var ns stringFlags
		fs.Var(&ns, "n", "require membership in this Service namespace")
		rest := parse(fs, args)
		fl = append(fl, rest...)
		return apply(ctx, out, nil, fl, *dry, ns)
	case "check":
		fs := flag.NewFlagSet("check", flag.ExitOnError)
		var fl files
		fs.Var(&fl, "f", "YAML file, directory or - (repeatable)")
		fl = append(fl, parse(fs, args)...)
		if len(fl) == 0 {
			return errors.New("usage: nothing check -f FILE...")
		}
		objs, err := spec.ReadFiles(fl)
		if err != nil {
			return err
		}
		for _, o := range objs {
			fmt.Fprintf(out, "%s ok\n", o.Ref())
		}
		return nil
	case "edit":
		fs := flag.NewFlagSet("edit", flag.ExitOnError)
		dry := fs.Bool("dry", false, "only say what would change")
		return edit(ctx, out, cli(), parse(fs, args), *dry)
	case "get":
		return get(ctx, out, nil, args)
	case "stage":
		return stageCmd(ctx, out, args, bearerClient)
	case "preview":
		return previewCmd(ctx, out, args, bearerClient)
	case "pr":
		return prCmd(ctx, out, args, nil)
	case "commit-status":
		return commitStatus(ctx, os.Stdin, out, args, nil)
	case "artifact":
		return artifact(ctx, out, args)
	case "post-receive":
		return postReceive(ctx, os.Stdin, out, args, hookClient)
	case "hook":
		return hookCmd(ctx, out, args)
	case "web":
		fs := flag.NewFlagSet("web", flag.ExitOnError)
		socket := fs.String("socket", "", "Unix socket in a private directory")
		origin := fs.String("origin", "", "HTTPS origin of the authenticating proxy")
		metrics := fs.String("metrics", "", "Prometheus base URL for node history")
		showAudit := fs.Bool("audit", false, "show committed mutations to console users")
		var monitor backupMonitor
		monitor.flags(fs)
		repo := fs.String("git-repo", "", "absolute path of a trusted local checkout")
		remote := fs.String("git-remote", "", "anonymous HTTPS Git URL instead of -git-repo")
		branch := fs.String("git-branch", "", "branch to fetch from -git-remote")
		dir := fs.String("git-dir", "", "repository-relative manifest directory")
		set := fs.String("git-set", "", "gitset label to compare")
		values := fs.Bool("git-values", false, "show live and Git values for selected policy fields")
		github := fs.String("git-github", "", "offer GitHub PRs instead of live edits (OWNER/REPO:BASE)")
		prSocket := fs.String("git-pr-socket", "", "private nothing pr serve socket for draft submission")
		if len(parse(fs, args)) != 0 {
			return errors.New("web takes flags only")
		}
		git, err := webGit(*repo, *remote, *branch, *dir, *set, *github)
		if err != nil {
			return err
		}
		if os.Getenv("NOTHING_GITHUB_PR_TOKEN") != "" {
			return errors.New("keep NOTHING_GITHUB_PR_TOKEN out of web; use nothing pr serve separately")
		}
		if *prSocket != "" {
			if git == nil || git.GitHub == nil || !filepath.IsAbs(*prSocket) || filepath.Clean(*prSocket) != *prSocket ||
				*prSocket == *socket || *branch != "" && *branch != git.GitHub.Base {
				return errors.New("-git-pr-socket needs a separate absolute socket and -git-github with a matching base branch")
			}
			git.Draft = prClient(prTransport(*prSocket), *git.GitHub)
		}
		if *values {
			if git == nil {
				return errors.New("-git-values requires a Git comparison source")
			}
			git.ShowValues = true
		}
		backup, err := monitor.reader(fs)
		if err != nil {
			return err
		}
		return web.Serve(ctx, cli(), *socket, *origin, web.Sources{Metrics: *metrics, Git: git, Backup: backup, Audit: *showAudit})
	case "ui":
		return runUI(ctx, out, cli(), args)
	case "top":
		c := cli()
		c.HTTP.Timeout = 10 * time.Second
		return top(ctx, out, c, args)
	case "delete":
		return deleteCmd(ctx, out, cli(), args)
	case "guard":
		return guardRollout(ctx, out, cli(), args)
	case "recommend":
		c := cli()
		c.HTTP.Timeout = 10 * time.Second
		return recommend(ctx, out, c, args)
	case "autoscale":
		return autoscale(ctx, out, nil, args)
	case "rollback":
		c, err := bearerClient("rollback")
		if err != nil {
			return err
		}
		return rollback(ctx, out, c, args)
	case "logs":
		return logs(ctx, out, os.Stderr, cli(), args)
	case "run":
		c, err := bearerClient("run")
		if err != nil {
			return err
		}
		return runCmd(ctx, out, c, args)
	case "cancel", "approve", "rerun":
		return runAction(ctx, out, cli(), cmd, args)
	case "secret":
		if len(args) > 0 && args[0] == "check" {
			c, err := bearerClient("secret check")
			if err != nil {
				return err
			}
			return secretCheck(ctx, out, c, args[1:])
		}
		if len(args) == 3 && args[0] == "set" {
			v, err := io.ReadAll(os.Stdin)
			if err != nil {
				return err
			}
			return secretSet(ctx, out, cli(), args[1], args[2], string(v))
		}
		if len(args) != 2 || args[0] != "reveal" {
			return errors.New("usage: nothing secret check [-o json] NAME/VERSION | secret reveal NAME | secret set NAME KEY < FILE")
		}
		var o spec.Object
		if err := cli().Do(ctx, http.MethodGet, "/v1/objects/Secret/"+url.PathEscape(args[1])+"?reveal=1", nil, &o); err != nil {
			return err
		}
		var s spec.SecretSpec
		json.Unmarshal(o.Spec, &s)
		return printYAML(out, s.Data)
	case "node":
		if len(args) > 0 && args[0] == "gc" {
			return nodeGC(ctx, out, cli(), args[1:])
		}
		if len(args) != 2 {
			return errors.New("usage: nothing node drain|cordon|uncordon NODE")
		}
		var ns spec.NodeSpec
		switch args[0] {
		case "drain":
			ns = spec.NodeSpec{Unschedulable: true, Drain: true}
		case "cordon":
			ns = spec.NodeSpec{Unschedulable: true}
		case "uncordon":
		default:
			return errors.New("usage: nothing node drain|cordon|uncordon NODE")
		}
		if err := cli().Do(ctx, http.MethodPost, "/v1/nodes/"+url.PathEscape(args[1])+"/spec", ns, nil); err != nil {
			return err
		}
		fmt.Fprintf(out, "Node/%s %s\n", args[1], map[string]string{"drain": "draining", "cordon": "cordoned", "uncordon": "uncordoned"}[args[0]])
		return nil
	case "events", "audit", "observer", "upgrade", "canary":
		c, err := bearerClient(cmd)
		if err != nil {
			return err
		}
		switch cmd {
		case "audit":
			return audit(ctx, out, c, args)
		case "canary":
			return canaryCheck(ctx, out, c, args)
		case "upgrade":
			if len(args) > 0 && args[0] != "status" {
				return fleetUpgrade(ctx, out, c, args)
			}
			return upgradeStatus(ctx, out, c, args)
		case "observer":
			return observer(ctx, out, c, args)
		}
		return events(ctx, out, c, args)
	case "auth":
		return authCmd(ctx, out, args)
	case "worker":
		if len(args) > 0 && args[0] == "provision" {
			return workerProvision(ctx, args[1:])
		}
		return workerCredential(ctx, args)
	case "drift":
		return drift(ctx, out, cli(), args)
	case "sync":
		return syncCmd(ctx, out, args)
	case "dns-check":
		return dnsCheck(ctx, out, args)
	case "explain", "capacity", "why-pending", "dependencies":
		return diagnose(ctx, out, cli(), cmd, args)
	case "doctor":
		c := cli()
		c.HTTP.Timeout = 10 * time.Second
		return doctor(ctx, out, c, args)
	case "resilience":
		return resilience(ctx, out, cli(), args)
	case "snapshot":
		return snapshotCmd(ctx, out, args)
	case "raft":
		var st any
		switch {
		case len(args) == 0:
			if err := cli().Do(ctx, http.MethodGet, "/v1/status", nil, &st); err != nil {
				return err
			}
		case len(args) == 2 && (args[0] == "add" || args[0] == "remove"):
			path := map[string]string{"add": "/v1/raft/join", "remove": "/v1/raft/remove"}[args[0]]
			if err := cli().Do(ctx, http.MethodPost, path, map[string]string{"id": args[1]}, &st); err != nil {
				return err
			}
		default:
			return errors.New("usage: nothing raft [add|remove HOST:PORT]")
		}
		return printJSON(out, st)
	case "token":
		if len(args) == 2 && args[0] == "-run" {
			tok := cli().Token
			if !server.CanMint(tok) {
				return errors.New("token -run: needs the cluster token")
			}
			fmt.Fprintln(out, server.RunToken(tok, args[1]))
			return nil
		}
		if len(args) > 0 && args[0] == "-scrape" {
			tok := cli().Token
			if !server.CanMint(tok) {
				return errors.New("token -scrape: needs the cluster token")
			}
			fmt.Fprintln(out, server.ScrapeToken(tok))
			return nil
		}
		var b [32]byte
		rand.Read(b[:])
		fmt.Fprintln(out, hex.EncodeToString(b[:]))
		return nil
	case "cert":
		if len(args) > 0 && args[0] == "renew" {
			return certRenew(ctx, out, args[1:], renewalClient)
		}
		if len(args) > 0 && args[0] == "issue" {
			return certIssue(ctx, cli(), args[1:])
		}
		return cert(os.Stdin, out, args)
	case "version", "-v", "--version":
		fmt.Fprintln(out, "nothing", version)
		return nil
	case "help", "-h", "--help":
		fmt.Fprint(out, usage)
		return nil
	}
	return fmt.Errorf("unknown command %q; try nothing help", cmd)
}

func webGit(repo, remote, branch, dir, set, github string) (*web.GitSource, error) {
	if repo == "" && remote == "" && branch == "" && dir == "" && set == "" && github == "" {
		return nil, nil
	}
	if !validGitDir(dir) || spec.ValidName(set, 50) != nil {
		return nil, errors.New("Git drift requires -git-dir DIR -git-set NAME")
	}
	var upstream *gitRemote
	if remote != "" || branch != "" {
		upstream = parseGitRemote(remote, branch)
		if repo != "" || upstream == nil || upstream.protocol != "https" {
			return nil, errors.New("use -git-remote with an anonymous HTTPS URL and -git-branch NAME instead of -git-repo")
		}
	} else if !filepath.IsAbs(repo) {
		return nil, errors.New("Git drift requires -git-repo /absolute/path or -git-remote URL -git-branch NAME")
	}
	var links *web.GitHubLinks
	if github != "" {
		project, base, _ := strings.Cut(github, ":")
		if !validPRTarget(project, base) {
			return nil, errors.New("-git-github requires OWNER/REPO:BASE with a simple branch name")
		}
		links = &web.GitHubLinks{Repo: project, Base: base, Dir: dir}
	}
	return &web.GitSource{Set: set, GitHub: links, Read: func(ctx context.Context) (string, []*spec.Object, error) {
		if upstream != nil {
			return readWebRemote(ctx, upstream, dir)
		}
		return gitManifests(ctx, repo, dir)
	}}, nil
}

// A separate endpoint keeps old servers from ignoring the scope. Never
// interpret an explicit empty -n as an unscoped operation.
func namespaceClient(ctx context.Context, c *api.Client, ns []string) (*api.Client, string, error) {
	if len(ns) == 0 {
		if c == nil {
			c = cli()
		}
		return c, "/v1", nil
	}
	if len(ns) != 1 || spec.ValidName(ns[0], 63) != nil {
		return nil, "", errors.New("-n requires one Service namespace name")
	}
	if c == nil {
		var err error
		c, err = bearerClient("namespace")
		if err != nil {
			return nil, "", err
		}
	}
	if _, err := c.HTTPSRequests(ctx, http.MethodGet, "/"); err != nil {
		return nil, "", err
	}
	return c, "/v1/namespaces/" + ns[0], nil
}

func apply(ctx context.Context, out io.Writer, c *api.Client, paths []string, dry bool, ns []string) error {
	c, prefix, err := namespaceClient(ctx, c, ns)
	if err != nil {
		return err
	}
	if len(paths) == 0 {
		return errors.New("usage: nothing apply [-n NAMESPACE] [-dry] -f FILE|DIR|-")
	}
	objs, err := spec.ReadFiles(paths)
	if err != nil {
		return err
	}
	if len(objs) == 0 {
		return errors.New("no objects in those files")
	}
	if len(ns) > 0 {
		for _, o := range objs {
			if o.Kind != spec.KindService && o.Kind != spec.KindJob {
				return errors.New("apply -n takes only Services or Jobs")
			}
		}
	}
	path := prefix + "/apply"
	if dry {
		path += "?dry=1"
	}
	var rs []server.ApplyResult
	if err := c.Do(ctx, http.MethodPost, path, objs, &rs); err != nil {
		return err
	}
	return printApply(out, rs, dry)
}

func printApply(out io.Writer, rs []server.ApplyResult, dry bool) error {
	for _, r := range rs {
		suffix := ""
		if dry && r.Action != "unchanged" {
			suffix = " (dry run)"
		}
		fmt.Fprintf(out, "%s %s%s\n", r.Ref, r.Action, suffix)
	}
	return nil
}

func rollback(ctx context.Context, out io.Writer, c *api.Client, args []string) error {
	fs := flag.NewFlagSet("rollback", flag.ExitOnError)
	to := fs.Uint64("to", 0, "target generation (previous spec if unpinned and 0)")
	uid := fs.Uint64("uid", 0, "reviewed object UID, requires -version and -to")
	version := fs.Uint64("version", 0, "reviewed object version, requires -uid and -to")
	rest := parse(fs, args)
	if len(rest) != 2 {
		return errors.New("usage: nothing rollback KIND NAME [-to GEN [-uid U -version V]]")
	}
	// Even an explicit zero requests a checked restore, never a blind write.
	checked := false
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "uid" || f.Name == "version" {
			checked = true
		}
	})
	var path string
	if checked {
		kind, _ := spec.KnownKind(rest[0])
		var err error
		path, err = api.RestorePath(kind, rest[1], *uid, *version, *to)
		if err != nil {
			return err
		}
	} else {
		path = "/v1/objects/" + url.PathEscape(rest[0]) + "/" + url.PathEscape(rest[1]) + "/rollback?generation=" + strconv.FormatUint(*to, 10)
	}
	if strings.HasPrefix(c.Token, server.PromoterPrefix) {
		if !checked {
			return errors.New("delegated rollback requires -uid, -version and -to")
		}
		if _, err := httpsRequests(ctx, c, http.MethodPost, path); err != nil {
			return err
		}
	}
	var r server.ApplyResult
	if err := c.Do(ctx, http.MethodPost, path, nil, &r); err != nil {
		return err
	}
	fmt.Fprintf(out, "%s rolled back, now generation %d\n", r.Ref, r.Generation)
	return nil
}

// secretSet puts one key in a Secret and keeps the rest: the value comes
// from stdin, so it's on no command line, and only the key is printed.
func secretSet(ctx context.Context, out io.Writer, c *api.Client, name, key, value string) error {
	if key == "" {
		return errors.New("secret set: an empty key")
	}
	if value == "" {
		return fmt.Errorf("secret set: %s's value on stdin is empty", key)
	}
	for try := 1; ; try++ {
		o := spec.Object{Meta: spec.Meta{Kind: spec.KindSecret, Name: name}}
		var s spec.SecretSpec
		var cur spec.Object
		switch err := c.Do(ctx, http.MethodGet, "/v1/objects/Secret/"+url.PathEscape(name)+"?reveal=1", nil, &cur); {
		case err == nil:
			o.Labels, o.Owner, o.Set = cur.Labels, cur.Owner, cur.Set
			if err := json.Unmarshal(cur.Spec, &s); err != nil {
				return fmt.Errorf("secret %s: %w", name, err)
			}
		case !api.IsNotFound(err):
			return err
		}
		if s.Data == nil {
			s.Data = spec.StringMap{}
		}
		if s.Data[key] == value {
			fmt.Fprintf(out, "Secret/%s %s unchanged\n", name, key)
			return nil
		}
		s.Data[key] = value
		b, err := json.Marshal(s)
		if err != nil {
			return err
		}
		o.Spec = b
		// Only over the secret as it was read: somebody setting another
		// key meanwhile keeps theirs, and this goes again on top of it.
		err = c.Do(ctx, http.MethodPost, "/v1/apply?generation="+strconv.FormatUint(cur.Generation, 10), []*spec.Object{&o}, nil)
		var ae *api.Error
		if errors.As(err, &ae) && ae.Status == http.StatusConflict && try < 5 {
			continue
		}
		if err != nil {
			return err
		}
		fmt.Fprintf(out, "Secret/%s %s set\n", name, key)
		return nil
	}
}

// deleteCmd deletes an object, what files describe, or every object of
// a kind with some labels.
func deleteCmd(ctx context.Context, out io.Writer, c *api.Client, args []string) error {
	fs := flag.NewFlagSet("delete", flag.ExitOnError)
	var fl files
	fs.Var(&fl, "f", "delete what these files describe")
	sel := fs.String("l", "", "delete every object of the kind with these labels, a=b,c")
	rest := parse(fs, args)
	if *sel != "" {
		if len(rest) != 1 {
			return errors.New("usage: nothing delete KIND -l SELECTOR")
		}
		var objs []*spec.Object
		if _, err := c.Get(ctx, fmt.Sprintf("/v1/objects/%s?selector=%s", url.PathEscape(rest[0]), url.QueryEscape(*sel)), &objs); err != nil {
			return err
		}
		for _, o := range objs {
			if err := del(ctx, out, c, o.Kind, o.Name); err != nil && !api.IsNotFound(err) {
				return err
			}
		}
		if len(objs) == 0 {
			fmt.Fprintln(out, "nothing matches")
		}
		return nil
	}
	if len(fl) > 0 {
		objs, err := spec.ReadFiles(fl)
		if err != nil {
			return err
		}
		for _, o := range objs {
			if err := del(ctx, out, c, o.Kind, o.Name); err != nil && !api.IsNotFound(err) {
				return err
			}
		}
		return nil
	}
	if len(rest) != 2 {
		return errors.New("usage: nothing delete KIND NAME | KIND -l SELECTOR | -f FILE")
	}
	return del(ctx, out, c, rest[0], rest[1])
}

func del(ctx context.Context, out io.Writer, c *api.Client, kind, name string) error {
	if err := c.Do(ctx, http.MethodDelete, "/v1/objects/"+url.PathEscape(kind)+"/"+url.PathEscape(name), nil, nil); err != nil {
		return err
	}
	k, _ := spec.KnownKind(kind)
	fmt.Fprintf(out, "%s/%s deleted\n", k, name)
	return nil
}

func get(ctx context.Context, out io.Writer, c *api.Client, args []string) error {
	fs := flag.NewFlagSet("get", flag.ExitOnError)
	sel := fs.String("l", "", "label selector, a=b,c=d")
	format := fs.String("o", "", "yaml or json; a table when empty")
	watch := fs.Bool("w", false, "print again on every change")
	var ns stringFlags
	fs.Var(&ns, "n", "select a Service namespace")
	rest := parse(fs, args)
	c, prefix, err := namespaceClient(ctx, c, ns)
	if err != nil {
		return err
	}
	if *watch && strings.HasPrefix(c.Token, api.NamespaceAdminPrefix) {
		return errors.New("namespace administrator credentials do not support watches")
	}
	if len(ns) > 0 && len(rest) == 0 {
		return errors.New("get -n requires services or jobs")
	}
	if len(rest) == 0 {
		if *watch {
			return errors.New("get -w needs a KIND")
		}
		return getAll(ctx, out, c, *sel, *format)
	}
	if len(rest) > 2 {
		return errors.New("usage: nothing get [KIND [NAME]] [-n NAMESPACE] [-l a=b] [-o yaml|json] [-w]")
	}
	kind, ok := spec.KnownKind(rest[0])
	if !ok {
		return fmt.Errorf("no kind %q", rest[0])
	}
	if len(ns) > 0 && (kind != spec.KindService && kind != spec.KindJob || len(rest) == 2 && spec.ValidName(rest[1], 50) != nil) {
		return errors.New("get -n requires services or jobs [NAME]")
	}
	var index uint64
	for {
		var objs []*spec.Object
		var err error
		if len(rest) == 2 {
			var o spec.Object
			index, err = c.Get(ctx, fmt.Sprintf("%s/objects/%s/%s?index=%d&wait=5m", prefix, kind, url.PathEscape(rest[1]), index), &o)
			objs = []*spec.Object{&o}
		} else {
			index, err = c.Get(ctx, fmt.Sprintf("%s/objects/%s?selector=%s&index=%d&wait=5m", prefix, kind, url.QueryEscape(*sel), index), &objs)
		}
		if err != nil {
			return err
		}
		switch *format {
		case "json":
			if len(rest) == 2 {
				err = printJSON(out, objs[0])
			} else {
				err = printJSON(out, objs)
			}
		case "yaml":
			err = printObjectsYAML(out, objs)
		case "":
			err = table(out, kind, "NAME", objs)
			if err == nil && kind == spec.KindRun && len(rest) == 2 {
				fmt.Fprintln(out)
				err = runJobsTable(out, objs[0])
			}
		default:
			return fmt.Errorf("-o %s: yaml or json", *format)
		}
		if err != nil || !*watch {
			return err
		}
		fmt.Fprintln(out)
	}
}

// getAll prints every kind that has objects, a table each, the kind
// heading its name column; yaml and json put them all in one list.
func getAll(ctx context.Context, out io.Writer, c *api.Client, sel, format string) error {
	if format != "" && format != "yaml" && format != "json" {
		return fmt.Errorf("-o %s: yaml or json", format)
	}
	var services map[string]bool
	var all []*spec.Object
	first := true
	for _, kind := range spec.Kinds {
		var objs []*spec.Object
		if _, err := c.Get(ctx, fmt.Sprintf("/v1/objects/%s?selector=%s", kind, url.QueryEscape(sel)), &objs); err != nil {
			return err
		}
		// A selector can hide a Route's canary even when it exists.
		if kind == spec.KindService && sel == "" && format == "" {
			services = serviceNames(objs)
		}
		if len(objs) == 0 {
			continue
		}
		if format != "" {
			all = append(all, objs...)
			continue
		}
		if !first {
			fmt.Fprintln(out)
		}
		first = false
		rows, err := rowsWithServices(kind, strings.ToUpper(kind), objs, services)
		if err != nil {
			return err
		}
		if err := writeRows(out, rows); err != nil {
			return err
		}
	}
	switch format {
	case "json":
		if all == nil {
			all = []*spec.Object{}
		}
		return printJSON(out, all)
	case "yaml":
		return printObjectsYAML(out, all)
	}
	return nil
}

func printJSON(out io.Writer, v any) error {
	enc := json.NewEncoder(out)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

func printYAML(out io.Writer, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	var raw any
	json.Unmarshal(b, &raw)
	enc := yaml.NewEncoder(out)
	enc.SetIndent(2)
	if err := enc.Encode(raw); err != nil {
		return err
	}
	return enc.Close()
}

func printObjectsYAML(out io.Writer, objs []*spec.Object) error {
	for i, o := range objs {
		if i > 0 {
			fmt.Fprintln(out, "---")
		}
		if err := printYAML(out, o); err != nil {
			return err
		}
	}
	return nil
}

func age(t time.Time) string {
	if t.IsZero() {
		return "-"
	}
	d := time.Since(t).Round(time.Second)
	switch {
	case d < time.Minute:
		return d.String()
	case d < time.Hour:
		return fmt.Sprintf("%dm", int(d.Minutes()))
	case d < 48*time.Hour:
		return fmt.Sprintf("%dh", int(d.Hours()))
	}
	return fmt.Sprintf("%dd", int(d.Hours()/24))
}

func dash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}

// table prints objs of one kind, title heading the name column.
func table(out io.Writer, kind, title string, objs []*spec.Object) error {
	rows, err := tableRows(kind, title, objs)
	if err != nil {
		return err
	}
	return writeRows(out, rows)
}

func writeRows(out io.Writer, rows [][]string) error {
	w := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	for _, r := range rows {
		fmt.Fprintln(w, strings.Join(r, "\t"))
	}
	return w.Flush()
}

// tableRows is table's cells: the heading, then a row for each of objs
// in turn.
func tableRows(kind, title string, objs []*spec.Object) ([][]string, error) {
	return rowsWithServices(kind, title, objs, nil)
}

func serviceNames(objs []*spec.Object) map[string]bool {
	names := make(map[string]bool, len(objs))
	for _, o := range objs {
		names[o.Name] = true
	}
	return names
}

// A nil services map means we don't have a complete Service list.
func rowsWithServices(kind, title string, objs []*spec.Object, services map[string]bool) ([][]string, error) {
	var rows [][]string
	row := func(cols ...any) {
		r := make([]string, len(cols))
		for i, c := range cols {
			r[i] = strings.Map(func(ch rune) rune {
				if !unicode.IsPrint(ch) {
					return '?'
				}
				return ch
			}, fmt.Sprint(c))
		}
		rows = append(rows, r)
	}
	switch kind {
	case spec.KindService:
		row(title, "READY", "UPDATED", "GEN", "AGE", "MESSAGE")
		for _, o := range objs {
			s, err := spec.Decode[spec.ServiceSpec, spec.ServiceStatus](o)
			if err != nil {
				return nil, err
			}
			want := "every"
			if !s.Spec.Every {
				want = strconv.Itoa(s.Spec.ReplicaCount())
			}
			row(s.Name, fmt.Sprintf("%d/%s", s.Status.Ready, want), s.Status.Updated, s.Generation, age(s.Created), dash(s.Status.Message))
		}
	case spec.KindJob:
		row(title, "PHASE", "TRIES", "STARTED", "FINISHED", "MESSAGE")
		for _, o := range objs {
			j, err := spec.Decode[spec.JobSpec, spec.JobStatus](o)
			if err != nil {
				return nil, err
			}
			phase := dash(j.Status.Phase)
			if j.Spec.Cancel && !j.Status.Done() {
				phase += ",cancelling"
			}
			row(j.Name, phase, j.Status.Attempts, age(j.Status.Started), age(j.Status.Finished), dash(j.Status.Message))
		}
	case spec.KindWorkflow:
		row(title, "JOBS", "RUNS", "PENDING", "RUNNING", "LAST", "PHASE", "SUCCEEDED", "MESSAGE")
		for _, o := range objs {
			w, err := spec.Decode[spec.WorkflowSpec, spec.WorkflowStatus](o)
			if err != nil {
				return nil, err
			}
			row(w.Name, len(w.Spec.Jobs), w.Status.Runs, w.Status.Pending, w.Status.Running, dash(w.Status.Last), dash(w.Status.LastPhase), age(w.Status.LastSuccess), dash(w.Status.Message))
		}
	case spec.KindRun:
		row(title, "WORKFLOW", "PHASE", "PRIORITY", "KEY", "JOBS", "BY", "STARTED", "TOOK", "MESSAGE")
		for _, o := range objs {
			r, err := spec.Decode[spec.WorkflowRunSpec, spec.WorkflowRunStatus](o)
			if err != nil {
				return nil, err
			}
			done := 0
			for _, js := range r.Status.Jobs {
				if js.Final() {
					done++
				}
			}
			took := "-"
			if !r.Status.Started.IsZero() {
				end := r.Status.Finished
				if end.IsZero() {
					end = time.Now()
				}
				took = end.Sub(r.Status.Started).Round(time.Second).String()
			}
			phase := dash(r.Status.Phase)
			if r.Spec.Cancel && !r.Status.Done() {
				phase += ",cancelling"
			}
			row(r.Name, r.Spec.Workflow, phase, r.Spec.Priority, dash(r.Spec.Key), fmt.Sprintf("%d/%d", done, len(r.Spec.Jobs)), dash(r.Spec.By), age(r.Status.Started), took, dash(r.Status.Message))
		}
	case spec.KindSchedule:
		row(title, "CRON", "LAST", "NEXT", "LAST RUN", "MESSAGE")
		for _, o := range objs {
			s, err := spec.Decode[spec.ScheduleSpec, spec.ScheduleStatus](o)
			if err != nil {
				return nil, err
			}
			next := "-"
			if !s.Status.Next.IsZero() {
				next = "in " + time.Until(s.Status.Next).Round(time.Second).String()
			}
			if s.Spec.Suspend {
				next = "suspended"
			}
			row(s.Name, s.Spec.Cron, age(s.Status.Last), next, dash(s.Status.LastJob), dash(s.Status.Message))
		}
	case spec.KindRoute:
		row(title, "HOST", "PATH", "SERVICE", "PORT")
		for _, o := range objs {
			r, err := spec.Decode[spec.RouteSpec, spec.RouteStatus](o)
			if err != nil {
				return nil, err
			}
			target := r.Spec.Service
			if canary := r.Spec.CanaryService; canary != "" {
				weight, phase := spec.CanaryTraffic(r)
				target += fmt.Sprintf(" + %d%% %s", weight, canary)
				if phase != "" {
					target += " (" + phase + ")"
					if (phase == "gated" || phase == r.Spec.CanaryMetricPhase()) && r.Status.Awaiting > 0 {
						target += fmt.Sprintf(" approve %d%% at version %d", r.Status.Awaiting, r.Version)
					}
				}
				if services != nil && !services[canary] {
					target += " (missing)"
				}
			}
			row(r.Name, r.Spec.Host, r.Spec.Path, target, dash(r.Spec.Port))
		}
	case spec.KindRepository:
		row(title, "UID", "VERSION", "MODE", "INTERVAL", "BRANCH", "PATH", "URL", "APPROVED")
		for _, o := range objs {
			r, err := spec.Decode[spec.RepositorySpec, struct{}](o)
			if err != nil {
				return nil, err
			}
			p := r.Spec
			row(r.Name, r.UID, r.Version, p.Mode, p.Interval.D(), p.Branch, p.Path, p.URL, dash(p.ApprovedCommit))
		}
	case spec.KindPool:
		row(title, "CLOUD", "NODES", "DESIRED", "MIN", "MAX", "CHANGED", "MESSAGE")
		for _, o := range objs {
			p, err := spec.Decode[spec.PoolSpec, spec.PoolStatus](o)
			if err != nil {
				return nil, err
			}
			where := "-"
			if a := p.Spec.AWS; a != nil {
				where = "aws " + a.Region + "/" + a.Group
			} else if g := p.Spec.GCP; g != nil {
				where = "gcp " + g.Zone + "/" + g.Group
			}
			row(p.Name, where, p.Status.Nodes, p.Status.Desired, p.Spec.Min, p.Spec.Max, age(p.Status.Changed), dash(p.Status.Message))
		}
	case spec.KindSecret, spec.KindConfig:
		row(title, "KEYS", "AGE")
		for _, o := range objs {
			var s spec.ConfigSpec
			json.Unmarshal(o.Spec, &s)
			keys := make([]string, 0, len(s.Data))
			for k := range s.Data {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			row(o.Name, dash(strings.Join(keys, ",")), age(o.Updated))
		}
	case spec.KindNode:
		row(title, "READY", "IP", "RUNTIMES", "LIMITS", "OS", "VERSION", "SUPERVISOR", "INSTALLED", "LABELS", "MESSAGE")
		for _, o := range objs {
			n, err := spec.Decode[spec.NodeSpec, spec.NodeStatus](o)
			if err != nil {
				return nil, err
			}
			ready := "yes"
			if !n.Status.Ready {
				ready = "no"
			}
			if n.Spec.Drain {
				ready += ",draining"
			} else if n.Spec.Unschedulable {
				ready += ",cordoned"
			}
			if n.Status.RecoveryOnly {
				ready += ",recovery-only"
			}
			row(n.Name, ready, n.Status.IP, strings.Join(n.Status.Runtimes, ","), dash(strings.Join(n.Status.Limits, ",")), n.Status.OS+"/"+n.Status.Arch,
				dash(n.Status.Version), dash(n.Status.SupervisorVersion), dash(n.Status.InstalledVersion),
				dash(spec.Selector(n.Labels).String()), dash(n.Status.Message))
		}
	case spec.KindInstance:
		row(title, "OWNER", "NODE", "PHASE", "READY", "RESTARTS", "AGE", "MESSAGE")
		for _, o := range objs {
			in, err := spec.Decode[spec.InstanceSpec, spec.InstanceStatus](o)
			if err != nil {
				return nil, err
			}
			phase := dash(in.Status.Phase)
			if in.Spec.Desired == spec.DesiredStop && !in.Status.Terminal() {
				phase += ",stopping"
			}
			ready := "no"
			if in.Status.Ready {
				ready = "yes"
			}
			msg := in.Status.Message
			if msg == "" {
				msg = in.Spec.Reason
			}
			row(in.Name, in.Owner, in.Spec.Node, phase, ready, in.Status.Restarts, age(in.Created), dash(msg))
		}
	}
	return rows, nil
}
