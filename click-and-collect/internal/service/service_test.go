// This code is meant to illustrate concepts from the book "Event-Driven Architecture". It
// may be lacking in other aspects that are not relevant to that goal.
//
// Copyright (c) 2026 Lutz Huehnken
// SPDX-License-Identifier: MIT

package service

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"syscall"
	"testing"
	"time"
)

// scenarioVariable tells the test binary to act as a service instead of running
// the tests. Run exits the process, so it can only be tested in a separate one.
const scenarioVariable = "SERVICE_TEST_SCENARIO"

// noCollector points the service to an address where no collector listens. That must
// affect neither the service nor its shutdown.
const noCollector = "OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:1"

func TestMain(m *testing.M) {
	switch os.Getenv(scenarioVariable) {
	case "":
		os.Exit(m.Run())
	case "stops when asked":
		Run("test", func(ctx context.Context) error {
			defer fmt.Println("cleaned up")
			fmt.Println("started")
			<-ctx.Done()
			return nil
		})
	case "fails":
		Run("test", func(ctx context.Context) error {
			defer fmt.Println("cleaned up")
			fmt.Println("started")
			return errors.New("failure")
		})
	case "hangs during shutdown":
		Run("test", func(ctx context.Context) error {
			fmt.Println("started")
			<-ctx.Done()
			fmt.Println("shutting down")
			time.Sleep(time.Minute)
			return nil
		})
	}
}

func TestRun(t *testing.T) {
	tests := []struct {
		name     string
		scenario string
		// signals are sent one by one, each after the service has printed a line.
		signals      []syscall.Signal
		wantOutput   []string
		wantExitCode int
	}{
		{name: "SIGTERM shuts down cleanly", scenario: "stops when asked",
			signals: []syscall.Signal{syscall.SIGTERM}, wantOutput: []string{"started", "cleaned up"}, wantExitCode: 0},
		{name: "SIGINT shuts down cleanly", scenario: "stops when asked",
			signals: []syscall.Signal{syscall.SIGINT}, wantOutput: []string{"started", "cleaned up"}, wantExitCode: 0},
		{name: "error sets the exit code after cleaning up", scenario: "fails",
			wantOutput: []string{"started", "cleaned up"}, wantExitCode: 1},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			output, exitCode := runScenario(t, test.scenario, test.signals)
			if fmt.Sprint(output) != fmt.Sprint(test.wantOutput) {
				t.Errorf("output = %q, want %q", output, test.wantOutput)
			}
			if exitCode != test.wantExitCode {
				t.Errorf("exit code = %d, want %d", exitCode, test.wantExitCode)
			}
		})
	}
}

func TestSecondSignalEndsHangingShutdown(t *testing.T) {
	// The default behavior is restored concurrently with the start of the shutdown,
	// so the second signal is repeated until it takes effect.
	command := exec.Command(os.Args[0])
	command.Env = append(os.Environ(), scenarioVariable+"=hangs during shutdown", noCollector)
	stdout, err := command.StdoutPipe()
	if err != nil {
		t.Fatalf("connecting to output: %v", err)
	}
	if err := command.Start(); err != nil {
		t.Fatalf("starting process: %v", err)
	}
	defer command.Process.Kill()
	lines := bufio.NewScanner(stdout)
	lines.Scan() // started
	command.Process.Signal(syscall.SIGTERM)
	lines.Scan() // shutting down

	ended := make(chan error, 1)
	go func() { ended <- command.Wait() }()
	deadline := time.After(10 * time.Second)
	for {
		command.Process.Signal(syscall.SIGTERM)
		select {
		case <-ended:
			status, ok := command.ProcessState.Sys().(syscall.WaitStatus)
			if !ok || !status.Signaled() || status.Signal() != syscall.SIGTERM {
				t.Errorf("process ended with %v, want termination by SIGTERM", command.ProcessState)
			}
			return
		case <-deadline:
			t.Fatal("process did not end")
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// runScenario runs a scenario of TestMain in a new process, and returns the lines
// it printed and its exit code.
func runScenario(t *testing.T, scenario string, signals []syscall.Signal) ([]string, int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	command := exec.CommandContext(ctx, os.Args[0])
	command.Env = append(os.Environ(), scenarioVariable+"="+scenario, noCollector)
	stdout, err := command.StdoutPipe()
	if err != nil {
		t.Fatalf("connecting to output: %v", err)
	}
	if err := command.Start(); err != nil {
		t.Fatalf("starting process: %v", err)
	}
	var output []string
	for lines := bufio.NewScanner(stdout); lines.Scan(); {
		output = append(output, lines.Text())
		if len(signals) > 0 {
			if err := command.Process.Signal(signals[0]); err != nil {
				t.Fatalf("sending signal: %v", err)
			}
			signals = signals[1:]
		}
	}
	// A non-zero exit code is reported as an error, but is what some tests expect.
	if err := command.Wait(); err != nil && command.ProcessState == nil {
		t.Fatalf("waiting for process: %v", err)
	}
	return output, command.ProcessState.ExitCode()
}
