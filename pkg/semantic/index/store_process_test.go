//go:build linux || darwin || freebsd

package index

import (
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"
)

// Exit without cleanup on either side of the CURRENT rename. This tests
// process death and lock release, not filesystem behavior during power loss.
func TestStoreProcessExitAtCurrent(t *testing.T) {
	const crashCode = 42
	if root := os.Getenv("FTS_TEST_CRASH_STORE"); root != "" {
		s, err := Open(t.Context(), root, OpenOptions{})
		if err != nil {
			t.Fatal(err)
		}
		stop := func(step checkpoint) error {
			if step == checkpointReplaceCurrent {
				// Signal that the root lock is held, then wait for the parent.
				if _, err := os.Stdout.Write([]byte{'!'}); err != nil {
					return err
				}
				if _, err := io.ReadFull(os.Stdin, make([]byte, 1)); err != nil {
					return err
				}
				os.Exit(crashCode)
			}
			return nil
		}
		if os.Getenv("FTS_TEST_CRASH_PHASE") == "before" {
			s.state.cfg.checkpoints.beforeStep = stop
		} else {
			s.state.cfg.checkpoints.afterStep = stop
		}
		storeAdd(t, s, "new")
		t.Fatal("commit missed checkpoint")
	}

	for _, phase := range []string{"before", "after"} {
		t.Run(phase, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			s := createTestStore(t)
			base := storeAdd(t, s, "old")
			root := s.state.root
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestStoreProcessExitAtCurrent$")
			cmd.Env = append(os.Environ(), "FTS_TEST_CRASH_STORE="+root, "FTS_TEST_CRASH_PHASE="+phase)
			cmd.Stderr = os.Stderr
			in, err := cmd.StdinPipe()
			if err != nil {
				t.Fatal(err)
			}
			out, err := cmd.StdoutPipe()
			if err != nil {
				t.Fatal(err)
			}
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			defer func() {
				if cmd.ProcessState == nil {
					cancel()
					_ = cmd.Wait()
				}
			}()
			var signal [1]byte
			if _, err := io.ReadFull(out, signal[:]); err != nil || signal[0] != '!' {
				t.Fatalf("child did not reach checkpoint: %q, %v", signal, err)
			}
			if _, err := Open(ctx, root, OpenOptions{}); !errors.Is(err, ErrLocked) {
				t.Fatalf("Open during commit: %v", err)
			}
			if _, err := Create(ctx, root, s.Index().Config(), CreateOptions{}); !errors.Is(err, ErrLocked) {
				t.Fatalf("Create during commit: %v", err)
			}
			storeAdd(t, createTestStore(t), "other-root")
			assertDocumentIDs(t, s.Index(), []document.ID{"old"})
			if _, err := in.Write([]byte{'!'}); err != nil {
				t.Fatal(err)
			}
			var exit *exec.ExitError
			if err := cmd.Wait(); !errors.As(err, &exit) || exit.ExitCode() != crashCode {
				t.Fatalf("unexpected child exit: %v", err)
			}
			reopened := reopenTestStore(t, s)
			if phase == "before" {
				if reopened.Status().Generation != base {
					t.Fatal("unpublished generation promoted")
				}
				assertDocumentIDs(t, reopened.Index(), []document.ID{"old"})
			} else {
				assertDocumentIDs(t, reopened.Index(), []document.ID{"new", "old"})
				if err := s.Index().DeleteDocument(ctx, "old"); err != nil {
					t.Fatal(err)
				}
				if err := s.Index().Commit(ctx); !errors.Is(err, ErrStaleGeneration) {
					t.Fatalf("stale writer: %v", err)
				}
			}
			storeAdd(t, reopened, "continued")
		})
	}
}
