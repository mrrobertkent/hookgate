package relay

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/mrrobertkent/hookgate/internal/contract"
	"github.com/mrrobertkent/hookgate/internal/testutil"
)

const (
	imageBroker   = "nats:2.15.3-alpine@sha256:558394a23dd3c36f2d3a64b51865fd09908010e80a542cea5e75c2af543ed62a"
	imageFixture  = "/relay-fixture"
	imageProbeDir = "/probe"
	imageConfig   = "/etc/hookgate/relay.yaml"

	imageWorkBudget   = 9 * time.Minute // Leave time for cleanup before the CI test binary times out at 13m.
	imagePullBudget   = 2 * time.Minute
	imageDockerStart  = 90 * time.Second
	imagePhaseBudget  = 10 * time.Second
	imageReplayBudget = 75 * time.Second // The CLI can spend 30 seconds each connecting and replaying.
	imageProbeBudget  = 2 * time.Second
	imageLogBudget    = 3 * time.Second
	imageCleanBudget  = 15 * time.Second
	imageHandlerStart = 4 * time.Second
	imageHandlerLimit = 6 * time.Second
	imageStopGrace    = 15 * time.Second
)

func TestRelayImageReapsOrphans(t *testing.T) {
	image := os.Getenv("HOOKGATE_RELAY_TEST_IMAGE")
	if image == "" {
		t.Skip("set HOOKGATE_RELAY_TEST_IMAGE to a locally built relay image")
	}
	ctx, cancel := context.WithTimeout(t.Context(), imageWorkBudget)
	defer cancel()
	fixture := relayImageFixture(t, ctx, image)
	run := "hookgate-relay-test-" + filepath.Base(filepath.Dir(t.TempDir()))
	network := run + "-network"
	networkCreated := false
	t.Cleanup(func() { removeImageDocker(t, "network", network, networkCreated) })
	runDocker(t, ctx, imageDockerStart, "network", "create", "--label", imageLabel(run), network)
	networkCreated = true
	if imageCommand(t, ctx, imagePhaseBudget, run+"-version", image, nil, "version") == "" {
		t.Fatal("relay image returned an empty version")
	}
	runDocker(t, ctx, imagePullBudget, "pull", imageBroker)
	broker := run + "-broker"
	startImageContainer(t, ctx, broker, imageBroker, []string{"--network", network, "--network-alias", "broker",
		"-p", "127.0.0.1::4222"}, "-js")
	addr := runDocker(t, ctx, imageProbeBudget, "port", broker, "4222/tcp")
	var nc *nats.Conn
	t.Cleanup(func() {
		if nc != nil {
			nc.Close()
		}
	})
	waitImagePhase(t, ctx, imagePhaseBudget, "test broker did not start", func(ctx context.Context) error {
		// NATS uses the same timeout for the TCP dial and the protocol handshake.
		deadline, _ := ctx.Deadline()
		budget := min(500*time.Millisecond, time.Until(deadline)/2)
		if budget <= 0 {
			return context.DeadlineExceeded
		}
		var err error
		nc, err = nats.Connect("nats://"+addr, nats.Timeout(budget))
		return err
	})
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	testutil.CreateStream(t, js, jetstream.StreamConfig{
		Name: eventStream, Subjects: []string{"webhooks.events.>", "webhooks.replay.>"}, Duplicates: time.Minute,
	})
	dead := testutil.CreateStream(t, js, jetstream.StreamConfig{
		Name: deadStream, Subjects: []string{"webhooks.dead.>"}, Discard: jetstream.DiscardNew, Duplicates: time.Minute,
	})
	e := &env{nc: nc, js: js}

	for _, mode := range []string{"plain", "docker-init"} {
		t.Run(mode, func(t *testing.T) {
			probeRelayImage(t, ctx, e, dead, image, fixture, network, run+"-"+mode, mode)
		})
	}
}

func relayImageFixture(t *testing.T, ctx context.Context, image string) string {
	t.Helper()
	if fixture := os.Getenv("HOOKGATE_RELAY_TEST_FIXTURE"); fixture != "" {
		return fixture
	}

	args := []string{"image", "inspect", "--format", "{{.Os}}/{{.Architecture}}"}
	// Match the platform Docker create will use when the caller overrides the default.
	if platform := os.Getenv("DOCKER_DEFAULT_PLATFORM"); platform != "" {
		args = append(args, "--platform", platform)
	}
	platform := runDocker(t, ctx, imagePhaseBudget, append(args, image)...)
	goos, goarch, ok := strings.Cut(platform, "/")
	if !ok || goos != "linux" || goarch == "" {
		t.Fatalf("relay image %s has unsupported platform %q, want a Linux image", image, platform)
	}
	if runtime.GOOS == goos && runtime.GOARCH == goarch {
		return helperPath(t)
	}

	fixture := filepath.Join(t.TempDir(), "relay-fixture.test")
	cmd := exec.CommandContext(ctx, "go", "test", "-c", "-o", fixture, ".") //nolint:gosec // G204: builds the local test package.
	cmd.Env = append(cmd.Environ(), "GOOS="+goos, "GOARCH="+goarch, "CGO_ENABLED=0")
	t.Logf("building relay image fixture for %s", platform)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build relay fixture for %s: %v\n%s\nSet HOOKGATE_RELAY_TEST_FIXTURE to a prebuilt fixture for %s.",
			platform, err, out, platform)
	}
	return fixture
}

func probeRelayImage(t *testing.T, ctx context.Context, e *env, dead jetstream.Stream, image, fixture, network, container, mode string) {
	t.Helper()
	subject := "webhooks.events." + mode
	consumer := e.consumer(t, mode, func(c *jetstream.ConsumerConfig) {
		c.FilterSubjects[0] = subject
		c.AckWait = 30 * time.Second
	})
	dir := t.TempDir()
	// Allow the image's nonroot handler to report its child PIDs into the isolated fixture directory.
	if err := os.Chmod(dir, 0o777); err != nil { //nolint:gosec // G302: isolated test fixture shared with a nonroot container.
		t.Fatal(err)
	}
	configPath := filepath.Join(t.TempDir(), "relay.yaml")
	config := fmt.Sprintf(`
connection:
  nats: {urls: ["nats://broker:4222"], none: true}
stream: %s
consumer: %s
filter_subjects: [%s, webhooks.replay.%s]
max_attempts: 1
dead_letter: {stream: %s}
handler:
  command: {path: %s, args: [%s, image-handler], timeout: %s}
`, eventStream, mode, subject, mode, deadStream, imageFixture, helperArg, imageHandlerLimit)
	if err := os.WriteFile(configPath, []byte(config), 0o644); err != nil { //nolint:gosec // G306: credentials-free fixture read by the nonroot container.
		t.Fatal(err)
	}
	configMount := configPath + ":" + imageConfig + ":ro"
	args := []string{"--network", network, "-p", "127.0.0.1::9091",
		"-v", configMount, "-v", fixture + ":" + imageFixture + ":ro", "-v", dir + ":" + imageProbeDir}
	if mode == "docker-init" {
		args = append(args, "--init")
	}
	startImageContainer(t, ctx, container, image, args)
	admin := runDocker(t, ctx, imageProbeBudget, "port", container, "9091/tcp")
	waitImagePhase(t, ctx, imagePhaseBudget, "relay image did not become ready", func(ctx context.Context) error {
		ctx, cancel := context.WithTimeout(ctx, imageProbeBudget)
		defer cancel()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+admin+"/readyz", nil)
		if err != nil {
			return err
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return fmt.Errorf("readyz returned %d", resp.StatusCode)
		}
		return nil
	})
	imageCommand(t, ctx, imagePhaseBudget, container+"-healthcheck", image, []string{"--network", "container:" + container}, "healthcheck")

	timeoutID := mode + "-timeout"
	timeoutSeq := e.publish(t, pub{eventID: timeoutID, subject: subject, body: []byte("timeout")})
	// The relay's timeout includes process startup. Require the handler and a running grandchild
	// to report their PIDs within a shorter startup budget before measuring the kill and settlement.
	timeoutPIDs := waitImagePIDs(t, ctx, dir, "timeout-leader", "timeout")
	deadSubject := "webhooks.dead." + mode
	var timeoutRecord *jetstream.RawStreamMsg
	waitImagePhase(t, ctx, imagePhaseBudget, "command did not time out and dead-letter", func(ctx context.Context) error {
		msg, err := dead.GetLastMsgForSubject(ctx, deadSubject)
		if err != nil {
			return err
		}
		if msg.Header.Get(contract.HeaderEventID) != timeoutID ||
			msg.Header.Get(contract.HeaderDeadReason) != contract.DeadMaxAttempts ||
			msg.Header.Get(contract.HeaderDeadDetail) != "timed out after "+imageHandlerLimit.String() {
			return fmt.Errorf("unexpected timeout record headers: %v", msg.Header)
		}
		if err := imageDeliverySettled(ctx, consumer, timeoutSeq); err != nil {
			return err
		}
		timeoutRecord = msg
		return nil
	})
	checkImageReaped(t, ctx, container, timeoutPIDs)

	orphanSeq := e.publish(t, pub{eventID: mode + "-orphan", subject: subject, body: []byte("orphan")})
	orphanPIDs := waitImagePIDs(t, ctx, dir, "orphan")
	waitImagePhase(t, ctx, imagePhaseBudget, "successful orphan event did not settle", func(ctx context.Context) error {
		if err := imageDeliverySettled(ctx, consumer, orphanSeq); err != nil {
			return err
		}
		msg, err := dead.GetLastMsgForSubject(ctx, deadSubject)
		if err != nil {
			return err
		}
		if msg.Sequence != timeoutRecord.Sequence {
			return fmt.Errorf("orphan event was dead-lettered: %v", msg.Header)
		}
		return nil
	})
	checkImageReaped(t, ctx, container, orphanPIDs)
	if got := readImageProbe(t, dir, "orphan-parent"); got != "tini" {
		t.Fatalf("orphan was adopted by %q, want tini", got)
	}

	// Give the relay's 10-second connection drain time to finish after both events settle.
	runDocker(t, ctx, imageStopGrace+imagePhaseBudget, "stop", "-t", strconv.Itoa(int(imageStopGrace/time.Second)), container)
	checkImageExit(t, ctx, imagePhaseBudget, container)
	replay := imageCommand(t, ctx, imageReplayBudget, container+"-replay", image, []string{"--network", network, "-v", configMount},
		"replay", "-seq", strconv.FormatUint(timeoutRecord.Sequence, 10))
	if !strings.Contains(replay, " -> webhooks.replay."+mode) {
		t.Fatalf("relay image replay returned %q", replay)
	}
}

func imageDeliverySettled(ctx context.Context, consumer jetstream.Consumer, seq uint64) error {
	info, err := consumer.Info(ctx)
	if err != nil {
		return err
	}
	if info.AckFloor.Stream < seq || info.NumAckPending != 0 {
		return fmt.Errorf("ack floor %d, want at least %d with no pending acks", info.AckFloor.Stream, seq)
	}
	return nil
}

func imageLabel(name string) string { return "org.hookgate.test.image=" + name }

func startImageContainer(t *testing.T, ctx context.Context, name, image string, opts []string, args ...string) {
	t.Helper()
	created := false
	t.Cleanup(func() {
		if t.Failed() {
			logCtx, cancel := context.WithTimeout(context.Background(), imageLogBudget)
			defer cancel()
			logs, err := dockerOutput(logCtx, "logs", name)
			t.Logf("relay fixture logs (%v):\n%s", err, logs)
		}
		removeImageDocker(t, "container", name, created)
	})
	create := append([]string{"create", "--pull=never", "--name", name, "--label", imageLabel(name)}, opts...)
	create = append(create, image)
	runDocker(t, ctx, imageDockerStart, append(create, args...)...)
	created = true
	runDocker(t, ctx, imageDockerStart, "start", name)
}

func imageCommand(t *testing.T, ctx context.Context, budget time.Duration, name, image string, opts []string, args ...string) string {
	t.Helper()
	startImageContainer(t, ctx, name, image, opts, args...)
	checkImageExit(t, ctx, budget, name)
	return runDocker(t, ctx, imageLogBudget, "logs", name)
}

func checkImageExit(t *testing.T, ctx context.Context, budget time.Duration, name string) {
	t.Helper()
	if code := runDocker(t, ctx, budget, "wait", name); code != "0" {
		t.Fatalf("container %s exited %s, want 0", name, code)
	}
}

func removeImageDocker(t *testing.T, kind, name string, created bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), imageCleanBudget)
	defer cancel()
	args := []string{kind, "rm"}
	if kind == "container" {
		args = append(args, "-f")
	}
	args = append(args, name)
	tick := time.NewTicker(250 * time.Millisecond)
	defer tick.Stop()
	for {
		rmCtx, cancelAttempt := context.WithTimeout(ctx, 5*time.Second)
		out, err := dockerOutput(rmCtx, args...)
		cancelAttempt()
		// Docker's forced removal succeeds silently for a missing container.
		if err == nil && (created || out == name) {
			return
		}
		missing := err == nil || strings.Contains(out, "No such "+kind) ||
			(kind == "network" && strings.Contains(out, "network "+name+" not found"))
		if created && missing {
			return
		}
		// A canceled create can complete in the daemon after the first removal attempt.
		select {
		case <-ctx.Done():
			if !missing {
				t.Errorf("remove %s %s: %v\n%s", kind, name, err, out)
			}
			return
		case <-tick.C:
		}
	}
}

func runDocker(t *testing.T, ctx context.Context, budget time.Duration, args ...string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	out, err := dockerOutput(ctx, args...)
	if err != nil {
		t.Fatalf("docker %s: %v\n%s", strings.Join(args, " "), err, out)
	}
	return out
}

func dockerOutput(ctx context.Context, args ...string) (string, error) {
	out, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput() //nolint:gosec // G204: fixed commands operate on temporary test containers.
	return strings.TrimSpace(string(out)), err
}

func waitImagePhase(t *testing.T, ctx context.Context, budget time.Duration, phase string, check func(context.Context) error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for {
		err := check(ctx)
		if err == nil && ctx.Err() == nil {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("%s: %v (last check: %v)", phase, ctx.Err(), err)
		case <-tick.C:
		}
	}
}

func waitImagePIDs(t *testing.T, ctx context.Context, dir string, names ...string) []string {
	t.Helper()
	pids := make([]string, len(names))
	waitImagePhase(t, ctx, imageHandlerStart, "fixture did not report all started PIDs", func(context.Context) error {
		for i, name := range names {
			data, err := os.ReadFile(filepath.Join(dir, name)) //nolint:gosec // G304: reads a known file in the fixture directory.
			if err != nil {
				return err
			}
			value := strings.TrimSpace(string(data))
			if pid, parseErr := strconv.Atoi(value); parseErr != nil || pid <= 1 {
				return fmt.Errorf("invalid %s PID %q", name, value)
			}
			pids[i] = value
		}
		return nil
	})
	return pids
}

func checkImageReaped(t *testing.T, ctx context.Context, container string, pids []string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, imagePhaseBudget)
	defer cancel()
	args := []string{"exec", container, imageFixture, helperArg, "image-check-pids"}
	if out, err := dockerOutput(ctx, append(args, pids...)...); err != nil {
		t.Fatalf("handler descendants were not reaped: %v\n%s", err, out)
	}
}

func readImageProbe(t *testing.T, dir, name string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(dir, name)) //nolint:gosec // G304: reads a known file in the fixture directory.
	if err != nil {
		t.Fatal(err)
	}
	return strings.TrimSpace(string(b))
}

func imageHandler(body []byte, attempt int) int {
	mode := string(body)
	if attempt != 1 || (mode != "timeout" && mode != "orphan") {
		return 1
	}
	path, err := os.Executable()
	if err != nil {
		panic(err)
	}
	child := exec.Command(path, helperArg, "image-timeout-child") //nolint:gosec // G204: invokes this test fixture.
	if mode == "orphan" {
		child = exec.Command(path, helperArg, "image-orphan", strconv.Itoa(os.Getpid())) //nolint:gosec // G204: invokes this test fixture.
		child.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	}
	if err = child.Start(); err != nil {
		panic(err)
	}
	if mode == "timeout" {
		writeImageProbe("timeout-leader", strconv.Itoa(os.Getpid()))
		time.Sleep(time.Hour)
	}
	return 0
}

func imageTimeoutChild() int {
	writeImageProbe("timeout", strconv.Itoa(os.Getpid()))
	time.Sleep(time.Hour)
	return 0
}

func imageOrphan(formerParent string) int {
	writeImageProbe("orphan", strconv.Itoa(os.Getpid()))
	deadline := time.Now().Add(imagePhaseBudget)
	for strconv.Itoa(os.Getppid()) == formerParent {
		if time.Now().After(deadline) {
			panic("orphan's original parent did not exit")
		}
		time.Sleep(10 * time.Millisecond)
	}
	comm, err := os.ReadFile(fmt.Sprintf("/proc/%d/comm", os.Getppid()))
	if err != nil {
		panic(err)
	}
	writeImageProbe("orphan-parent", strings.TrimSpace(string(comm)))
	return 0
}

func writeImageProbe(name, value string) {
	if err := os.WriteFile(filepath.Join(imageProbeDir, name), []byte(value), 0o644); err != nil { //nolint:gosec // G306: test results are read by the host.
		panic(err)
	}
}

func imageCheckPIDs(pids []string) int {
	ids := make([]int, len(pids))
	for i, pid := range pids {
		n, err := strconv.Atoi(pid)
		if err != nil || n <= 1 {
			panic("invalid fixture PID")
		}
		ids[i] = n
	}
	// Leave time for the Docker client to receive the result within the host phase.
	deadline := time.Now().Add(imagePhaseBudget - time.Second)
	for {
		allGone := true
		for _, pid := range ids {
			if err := syscall.Kill(pid, 0); !errors.Is(err, syscall.ESRCH) {
				if time.Now().After(deadline) {
					fmt.Fprintf(os.Stderr, "fixture process %d remains in the PID namespace: %v\n", pid, err)
					return 1
				}
				allGone = false
			}
		}
		if allGone {
			return 0
		}
		time.Sleep(10 * time.Millisecond)
	}
}
