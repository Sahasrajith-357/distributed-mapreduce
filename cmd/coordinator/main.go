package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"time"

	"distributed-mapreduce/coordinator"
)

func main() {
	port := flag.String("port", ":1234", "TCP address to bind (e.g. :1234)")
	nReduce := flag.Int("nreduce", 10, "number of reduce tasks")
	flag.Parse()

	files := flag.Args() // input files: everything after the flags
	if len(files) == 0 {
		fmt.Fprintln(os.Stderr, "usage: coordinator [-port :1234] [-nreduce 10] file1 file2 ...")
		os.Exit(1)
	}

	// main is the ONLY place that reads the environment. NO S3 store
	// here, the coordinator is pure control plane and never touches object
	// storage. (S3 config env vars exist for the workers.)

	c := coordinator.NewCoordinator(files, *nReduce)

	go c.Sweep()

	// Serve in a goroutine so main can poll Done().
	go func() {
		if err := c.Serve(*port); err != nil {
			log.Fatalf("serve: %v", err)
		}
	}()

	// Poll until the job completes.
	for !c.Done() {
		time.Sleep(time.Second)
	}
	time.Sleep(time.Second) // grace pause: let in-flight workers get TaskExit

	// In an object store there is no canonical mr-out-Y name. The coordinator's
	// registry is the sole source of truth for what the job produced.
	keys, ok := c.ResultKeys()
	if !ok {
		log.Fatal("done but no result keys")
	}
	fmt.Println("job complete. output objects:")
	for y, k := range keys {
		fmt.Printf("  partition %d -> %s\n", y, k)
	}
}
