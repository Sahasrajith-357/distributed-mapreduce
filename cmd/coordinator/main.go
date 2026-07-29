package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"time"

	"distributed-mapreduce/coordinator"
	"distributed-mapreduce/s3store"
)

func main() {
	port := flag.String("port", ":1234", "TCP address to bind (e.g. :1234)")
	nReduce := flag.Int("nreduce", 10, "number of reduce tasks")
	gc := flag.Bool("gc", false, "delete non-blessed objects after the job completes")
	flag.Parse()

	files := flag.Args() // input files: everything after the flags
	if len(files) == 0 {
		fmt.Fprintln(os.Stderr, "usage: coordinator [-port :1234] [-nreduce 10] [-gc] file1 file2 ...")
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

	// Post-job cleanup. main is the only place that touches storage, and only
	// AFTER the job is done. the handlers and hot path never do.
	if *gc {
		store, err := s3store.NewS3Store(
			os.Getenv("S3_ENDPOINT"),
			os.Getenv("S3_BUCKET"),
			os.Getenv("AWS_ACCESS_KEY_ID"),
			os.Getenv("AWS_SECRET_ACCESS_KEY"),
		)
		if err != nil {
			log.Fatalf("gc: s3 store: %v", err)
		}
		keep, _ := c.BlessedFinalKeys()
		n, err := coordinator.GarbageCollect(store, keep)
		if err != nil {
			log.Printf("gc: %v", err)
		} else {
			fmt.Printf("garbage collected %d objects; %d final outputs remain\n", n, len(keep))
		}
	}
}
