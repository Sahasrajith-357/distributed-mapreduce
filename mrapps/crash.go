package main

import (
	"math/rand"
	"os"
	"strconv"
	"strings"
	"time"
	"unicode"

	"distributed-mapreduce/worker"
)

// maybeCrash sleeps a random short time and, with some probability, exits or
// pauses simulating slow and crashing workers so we can observe parallelism
// and fault tolerance.
func maybeCrash() {
	rr := rand.Int63() % 10000
	if rr < 3 {
		os.Exit(1) // ~0.03% per call, rare enough that tasks usually survive
	} else if rr < 10 {
		time.Sleep(time.Duration(rand.Int63()%200) * time.Millisecond)
	}
}

func Map(filename string, contents string) []worker.KeyValue {
	maybeCrash()

	ff := func(r rune) bool { return !unicode.IsLetter(r) }
	words := strings.FieldsFunc(contents, ff)
	kva := []worker.KeyValue{}
	for _, w := range words {
		kva = append(kva, worker.KeyValue{Key: w, Value: "1"})
	}
	return kva
}

func Reduce(key string, values []string) string {
	maybeCrash()
	return strconv.Itoa(len(values))
}
