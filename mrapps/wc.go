package main

import (
	"strconv"
	"strings"
	"unicode"

	"distributed-mapreduce/worker"
)

func Map(filename string, contents string) []worker.KeyValue {
	ff := func(r rune) bool { return !unicode.IsLetter(r) }
	words := strings.FieldsFunc(contents, ff)
	kva := []worker.KeyValue{}
	for _, w := range words {
		kva = append(kva, worker.KeyValue{Key: w, Value: "1"})
	}
	return kva
}

func Reduce(key string, values []string) string {
	return strconv.Itoa(len(values))
}
