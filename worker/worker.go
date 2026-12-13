package worker

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"log"
	"net/rpc"
	"sort"
	"time"

	"distributed-mapreduce/coordinator"
	"distributed-mapreduce/s3store"
)

// KeyValue must match the plugin's Map return type.
type KeyValue struct {
	Key   string
	Value string
}

const maxConnectRetries = 45 // ~90s at 2s each — exceeds coordinator's 60s input wait

// Run is the worker's main loop: request a task, do it, report, repeat.
func Run(coordAddr string, store *s3store.S3Store,
	mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {
	connectFailures := 0
	for {
		args := coordinator.RequestTaskArgs{}
		reply := coordinator.RequestTaskReply{}
		if !call(coordAddr, "Coordinator.RequestTask", &args, &reply) {
			// Can't reach the coordinator: assume the job is over and exit.
			connectFailures++
			if connectFailures >= maxConnectRetries {
				log.Printf("coordinator unreachable after %d tries; exiting", connectFailures)
				return
			}
			time.Sleep(2 * time.Second) // coordinator may still be starting
			continue
		}
		connectFailures = 0 // reset on any successful call
		switch reply.Type {
		case coordinator.TaskMap:
			if keys, ok := doMap(store, reply, mapf); ok {
				reportDone(coordAddr, coordinator.TaskMap, reply.TaskNumber, keys)
			}
		case coordinator.TaskReduce:
			if key, ok := doReduce(store, reply, reducef); ok {
				reportDone(coordAddr, coordinator.TaskReduce, reply.TaskNumber, []string{key})
			}
		case coordinator.TaskWait:
			time.Sleep(500 * time.Millisecond)
		case coordinator.TaskExit:
			return
		}
	}
}

func reportDone(addr string, t coordinator.TaskType, num int, keys []string) {
	args := coordinator.ReportTaskDoneArgs{Type: t, TaskNumber: num, OutputKeys: keys}
	reply := coordinator.ReportTaskDoneReply{}
	call(addr, "Coordinator.ReportTaskDone", &args, &reply)
}

// call dials the coordinator over TCP for a single RPC. Returns false on any
// transport failure, the loop treats that as "coordinator gone, exit."
func call(addr, method string, args, reply interface{}) bool {
	c, err := rpc.Dial("tcp", addr)
	if err != nil {
		return false
	}
	defer c.Close()
	if err := c.Call(method, args, reply); err != nil {
		log.Printf("rpc %s: %v", method, err)
		return false
	}
	return true
}

// newToken returns a fresh random token, unique PER ATTEMPT. the unit that
// can actually repeat. Called at the start of each task execution.
func newToken() string {
	b := make([]byte, 8)
	rand.Read(b)
	return hex.EncodeToString(b)
}

func doMap(store *s3store.S3Store, reply coordinator.RequestTaskReply,
	mapf func(string, string) []KeyValue) ([]string, bool) {

	taskNum := reply.TaskNumber
	nReduce := reply.NReduce

	// Input intermediate/output data all live in S3.
	content, err := store.Get(reply.InputFile) // S3 key; returns []byte
	if err != nil {
		log.Printf("map %d: read %s: %v", taskNum, reply.InputFile, err)
		return nil, false
	}

	// Run the application's Map.
	// no counting. All aggregation happens in reduce.
	kva := mapf(reply.InputFile, string(content))

	// Partition into nReduce buckets. ihash guarantees the same key from ANY
	// map task lands in the same bucket number.
	buckets := make([][]KeyValue, nReduce)
	for _, kv := range kva {
		y := ihash(kv.Key) % nReduce
		buckets[y] = append(buckets[y], kv)
	}

	// Fresh token PER ATTEMPT. Even this same worker running this
	// same task again later gets a different token, so
	// no two attempts ever collide on a key.
	token := newToken()

	// Write each bucket to a unique key and collect the R keys we wrote.
	// Every bucket is written, even empty ones, so reduce task Y can rely on
	// exactly one intermediate object existing per map task.
	outKeys := make([]string, nReduce)
	for y := 0; y < nReduce; y++ {
		data, err := json.Marshal(buckets[y]) // whole-bucket blob
		if err != nil {
			log.Printf("map %d: marshal bucket %d: %v", taskNum, y, err)
			return nil, false
		}
		key := fmt.Sprintf("mr-%d-%d-%s", taskNum, y, token)
		if err := store.Put(key, data); err != nil {
			log.Printf("map %d: put %s: %v", taskNum, key, err)
			return nil, false
		}
		outKeys[y] = key
	}

	// Return the R keys. The worker reports these to the coordinator, which
	// blesses them as row X of the registry IF this is the first attempt to
	// finish.
	return outKeys, true
}

// ihash: Masked non-negative so the modulo is always a valid
// bucket index.
func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

func doReduce(store *s3store.S3Store, reply coordinator.RequestTaskReply,
	reducef func(string, []string) string) (string, bool) {

	taskNum := reply.TaskNumber

	// Gather this partition from every map task. Each map output key carries the winning
	// attempt's token, a runtime fact. So the coordinator hands us the exact
	// blessed keys in reply.InputKeys (column Y of the registry).
	var kva []KeyValue
	for _, key := range reply.InputKeys {
		data, err := store.Get(key)
		if err != nil {
			// A blessed key that won't GET means a genuine fault (torn object,
			// deleted key, network). Every cause collapses to the same action:
			// fail the task, let it retry.
			log.Printf("reduce %d: get %s: %v", taskNum, key, err)
			return "", false
		}
		var bucket []KeyValue
		if err := json.Unmarshal(data, &bucket); err != nil {
			log.Printf("reduce %d: unmarshal %s: %v", taskNum, key, err)
			return "", false
		}
		kva = append(kva, bucket...)
	}

	// Sort by key so identical keys are adjacent
	sort.Slice(kva, func(i, j int) bool { return kva[i].Key < kva[j].Key })

	// Group runs of identical keys and call reducef once per key.
	var out bytes.Buffer
	i := 0
	for i < len(kva) {
		j := i + 1
		for j < len(kva) && kva[j].Key == kva[i].Key {
			j++
		}
		values := make([]string, 0, j-i)
		for k := i; k < j; k++ {
			values = append(values, kva[k].Value)
		}
		result := reducef(kva[i].Key, values)
		fmt.Fprintf(&out, "%v %v\n", kva[i].Key, result)
		i = j
	}

	// Fresh token PER ATTEMPT, same as map. Write the whole output as one
	// object to a unique key.
	token := newToken()
	key := fmt.Sprintf("mr-out-%d-%s", taskNum, token)
	if err := store.Put(key, out.Bytes()); err != nil {
		log.Printf("reduce %d: put %s: %v", taskNum, key, err)
		return "", false
	}

	// Return the single output key. The coordinator blesses it as
	// reduceOutputKeys[Y] if this attempt won.
	return key, true
}
