package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"plugin"

	"distributed-mapreduce/s3store"
	"distributed-mapreduce/worker"
)

func main() {
	coordAddr := flag.String("coordinator", "127.0.0.1:1234", "coordinator TCP address")
	pluginPath := flag.String("plugin", "", "path to application .so (e.g. wc.so)")
	flag.Parse()

	if *pluginPath == "" {
		fmt.Fprintln(os.Stderr, "usage: worker -coordinator 127.0.0.1:1234 -plugin wc.so")
		os.Exit(1)
	}

	mapf, reducef := loadPlugin(*pluginPath)

	// main is the ONLY place that reads the environment. Unlike the
	// coordinator, the worker IS the data plane, so it builds an S3 store.
	store, err := s3store.NewS3Store(
		os.Getenv("S3_ENDPOINT"),
		os.Getenv("S3_BUCKET"),
		os.Getenv("AWS_ACCESS_KEY_ID"),
		os.Getenv("AWS_SECRET_ACCESS_KEY"),
	)
	if err != nil {
		log.Fatalf("s3 store: %v", err)
	}

	worker.Run(*coordAddr, store, mapf, reducef)
}

// the application's Map/Reduce are local code loaded
// into this process, orthogonal to where data lives.
func loadPlugin(path string) (func(string, string) []worker.KeyValue, func(string, []string) string) {
	p, err := plugin.Open(path)
	if err != nil {
		log.Fatalf("cannot load plugin %v: %v", path, err)
	}
	xmapf, err := p.Lookup("Map")
	if err != nil {
		log.Fatalf("cannot find Map in %v: %v", path, err)
	}
	xreducef, err := p.Lookup("Reduce")
	if err != nil {
		log.Fatalf("cannot find Reduce in %v: %v", path, err)
	}
	return xmapf.(func(string, string) []worker.KeyValue),
		xreducef.(func(string, []string) string)
}
