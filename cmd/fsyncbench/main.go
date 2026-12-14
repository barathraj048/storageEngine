package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"time"

	"github.com/barathraj048/kvgo/internal/record"
	"github.com/barathraj048/kvgo/internal/segment"
)

type Counting struct {
	*segment.Writer
	n int
}

func (c *Counting) Sync() error {
	c.n++
	return c.Writer.Sync()
}

func main() {
	home, _ := os.UserHomeDir()
	dir := flag.String("dir", filepath.Join(home, "fsyncbench"), "Whare to write the benchmark")
	n := flag.Int("n", 100000, "Record per mode")
	size := flag.Int("value", 100, "Value size in bytes")
	interaval := flag.Duration("interval", 10*time.Millisecond, "Batch-Mode sync interval")
	flag.Parse()

	if err := os.MkdirAll(*dir, 0o755); err != nil {
		log.Fatal(err)
	}

	fmt.Printf("# fsync cost: %d puts of %d byte \n\n", *n, *size)
	fmt.Printf("%s/%s ,%d CPUs, %s .CPU : _____, disk : _____ , file sys: _____ \n\n",
		runtime.GOOS, runtime.GOARCH, runtime.NumCPU(), runtime.Version())
	fmt.Println("| mode   | writes/s | total | fsyncs |")
	fmt.Println("|--------|---------:|------:|-------:|")

	for id, mode := range []string{"always", "batch", "never"} {
		run(*dir, uint32(id+1), mode, *n, *size, *interaval)
	}
}

func run(dir string, id uint32, mode string, n, size int, intraval time.Duration) {
	os.Remove(segment.Name(dir, id))
	sw, err := segment.Create(dir, id, segment.KindLive)
	if err != nil {
		log.Fatal(err)
	}

	w := &Counting{Writer: sw}

	var mu sync.Mutex
	var loop *segment.Loop

	if mode == "batch" {
		loop = segment.Start(&mu, w, intraval)
	}

	value := make([]byte, size)
	var buf []byte
	start := time.Now()
	for i := 0; i < n; i++ {
		mu.Lock()
		buf = record.Encode(buf[:0], record.Record{Seq: uint64(i + 1), Key: fmt.Appendf(nil, "key-%09d", i), Value: value})
		if _, err = w.Append(buf); err != nil {
			log.Fatal(err)
		}

		if mode == "always" {
			if err = w.Sync(); err != nil {
				log.Fatal(err)
			}
		}
		mu.Unlock()
	} // the write loop ends here: everything below runs once per mode
	took := time.Since(start)

	if loop != nil {
		if err = loop.Stop(); err != nil {
			log.Fatal(err)
		}
	}
	if err = sw.Close(); err != nil { // final sync and close; after the clock stops, so not timed
		log.Fatal(err)
	}

	fmt.Printf("| %-6s | %8.0f | %5s | %6d |\n",
		mode, float64(n)/took.Seconds(), took.Round(time.Millisecond), w.n)
}
