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

	endpoint := os.Getenv("S3_ENDPOINT")
	bucket := os.Getenv("S3_BUCKET")
	accessKey := os.Getenv("AWS_ACCESS_KEY_ID")
	secretKey := os.Getenv("AWS_SECRET_ACCESS_KEY")
	if endpoint == "" || bucket == "" || accessKey == "" || secretKey == "" {
		log.Fatal("S3_ENDPOINT, S3_BUCKET, AWS_ACCESS_KEY_ID, and AWS_SECRET_ACCESS_KEY must be set")
	}

	store, err := s3store.NewS3Store(endpoint, bucket, accessKey, secretKey) // from env
	if err != nil {
		log.Fatal(err)
	}

	// after building the store from env, before NewCoordinator:
	const inputCompleteMarker = "input/_COMPLETE"

	var inputKeys []string
	deadline := time.Now().Add(60 * time.Second)
	for {
		// Wait for the completion marker, not just any input object.
		_, err := store.Get(inputCompleteMarker)
		if err == nil {
			// Marker present: input upload is finished. Now list the real inputs.
			keys, listErr := store.List("input/")
			if listErr != nil {
				log.Printf("waiting: marker present but list failed: %v", listErr)
			} else {
				// Exclude the marker itself from the task set.
				for _, k := range keys {
					if k != inputCompleteMarker {
						inputKeys = append(inputKeys, k)
					}
				}
				if len(inputKeys) > 0 {
					break
				}
				log.Printf("marker present but no input objects found")
			}
		} else {
			log.Printf("waiting for input completion marker ...")
		}

		if time.Now().After(deadline) {
			log.Fatalf("input not ready after 60s (no %s marker); did you seed the bucket?", inputCompleteMarker)
		}
		time.Sleep(2 * time.Second)
	}

	// main is the ONLY place that reads the environment. NO S3 store
	// here, the coordinator is pure control plane and never touches object
	// storage. (S3 config env vars exist for the workers.)
	c := coordinator.NewCoordinator(inputKeys, *nReduce)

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
		keep, _ := c.BlessedFinalKeys()
		n, err := coordinator.GarbageCollect(store, keep)
		if err != nil {
			log.Printf("gc: %v", err)
		} else {
			fmt.Printf("garbage collected %d objects; %d final outputs remain\n", n, len(keep))
		}
	}
}
