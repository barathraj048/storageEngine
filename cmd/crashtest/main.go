// Command crashtest kills a writing process at random moments and checks
// that every write it acknowledged survives the next Open.
//
//	go run ./cmd/crashtest -rounds 50     # prints the seed
//	go run ./cmd/crashtest -seed N        # replays a failure
package main

import (
	"bufio"
	"bytes"
	"errors"
	"flag"
	"fmt"
	"log"
	"math/rand/v2"
	"os"
	"os/exec"
	"strings"
	"time"

	kv "github.com/barathraj048/kvgo"
	"github.com/barathraj048/kvgo/bitcask"
)

func value(key string) []byte { return []byte(strings.Repeat(key, 3)) } // checkable, not random

func main() {
	if os.Getenv("CRASHTEST_CHILD") == "1" {
		child(os.Args[1], os.Args[2])
		return
	}
	rounds := flag.Int("rounds", 50, "how many times to kill the writer")
	seed := flag.Uint64("seed", uint64(time.Now().UnixNano()), "random seed; printed so a failure can be replayed")
	flag.Parse()
	log.Printf("seed=%d", *seed)
	rng := rand.New(rand.NewPCG(*seed, *seed))

	dir, err := os.MkdirTemp("", "crashtest-")
	if err != nil {
		log.Fatal(err)
	}
	defer os.RemoveAll(dir) // skipped by log.Fatalf, so a failing dir stays for you to inspect

	var acked []string // every key ever acknowledged, across all rounds
	for r := 0; r < *rounds; r++ {
		got, err := runChild(dir, r, time.Duration(20+rng.IntN(300))*time.Millisecond)
		if err != nil {
			log.Fatalf("round %d: %v (dir %s)", r, err, dir)
		}
		acked = append(acked, got...)
		if err := verify(dir, acked); err != nil {
			log.Fatalf("round %d: FAIL after %d acknowledged writes: %v (dir %s)", r, len(acked), err, dir)
		}
		log.Printf("round %d: killed after %d new writes; all %d acknowledged writes present", r, len(got), len(acked))
	}
}

// child writes forever. It prints a key only after Put has returned.
func child(dir, round string) {
	db, err := bitcask.Open(dir, kv.Options{SegmentSize: 32 << 10}) // small: rotate often
	if err != nil {
		log.Fatal(err)
	}
	for i := 0; ; i++ {
		key := fmt.Sprintf("r%s-k%07d", round, i)
		if err := db.Put([]byte(key), value(key)); err != nil {
			log.Fatal(err)
		}
		fmt.Println(key) // os.Stdout is unbuffered in Go: this is one write(2)
	}
}

// runChild starts this same program as a child writer, kills it with
// SIGKILL after the given time, and returns every key it acknowledged.
func runChild(dir string, round int, after time.Duration) ([]string, error) {
	cmd := exec.Command(os.Args[0], dir, fmt.Sprint(round))
	cmd.Env = append(os.Environ(), "CRASHTEST_CHILD=1")
	cmd.Stderr = os.Stderr
	out, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	time.AfterFunc(after, func() { cmd.Process.Kill() }) // SIGKILL on Linux
	var acked []string
	sc := bufio.NewScanner(out)
	for sc.Scan() { // runs until the pipe closes, i.e. the child is dead
		acked = append(acked, sc.Text())
	}
	// "signal: killed" is the expected outcome. Anything else means the
	// child stopped by itself: its Open or a Put failed.
	if err := cmd.Wait(); err != nil {
		var ee *exec.ExitError
		if !errors.As(err, &ee) || ee.ExitCode() != -1 {
			return nil, fmt.Errorf("child stopped on its own: %w", err)
		}
	}
	return acked, nil
}

// verify reopens the directory and checks every acknowledged key.
func verify(dir string, acked []string) error {
	db, err := bitcask.Open(dir, kv.Options{SegmentSize: 32 << 10})
	if err != nil {
		return fmt.Errorf("reopen: %w", err)
	}
	defer db.Close()
	for _, k := range acked {
		v, err := db.Get([]byte(k))
		if err != nil {
			return fmt.Errorf("acknowledged key %s: %w", k, err)
		}
		if !bytes.Equal(v, value(k)) {
			return fmt.Errorf("acknowledged key %s: wrong value %q", k, v)
		}
	}
	return nil
}
