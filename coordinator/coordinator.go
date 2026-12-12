package coordinator

import (
	"sync"
	"time"
)

type TaskState int

const (
	Idle TaskState = iota
	InProgress
	Completed
)

type JobPhase int

const (
	PhaseMap JobPhase = iota
	PhaseReduce
	PhaseDone
)

type Task struct {
	State     TaskState
	StartTime time.Time
	InputFile string //map tasks only
}

type Coordinator struct {
	mu sync.Mutex

	// immutable constants
	nMap    int
	nReduce int

	phase JobPhase

	// task state
	mapTasks         []Task
	reduceTasks      []Task
	completedMaps    int
	completedReduces int

	// registries: filled during runtime and cannot be predictwed at compile time
	// depends on the winning worker
	// mapOutputKeys[X][Y] = the blessed key of map task X's output for
	// reduce partition Y. A row is written on map completion; a column is
	// read on reduce assignment.
	mapOutputKeys [][]string

	// reduceOutputKeys[Y] = the blessed key of reduce task Y's final output.
	// This is the sole source of truth for what the job produced — there is
	// no canonical mr-out-Y name in an object store, only the winner's key.
	reduceOutputKeys []string
}

const taskTimeout = 10 * time.Second

func NewCoordinator(inputKeys []string, nReduce int) *Coordinator {
	nMap := len(inputKeys)
	c := &Coordinator{
		nMap:             nMap,
		nReduce:          nReduce,
		phase:            PhaseMap,
		mapTasks:         make([]Task, nMap),
		reduceTasks:      make([]Task, nReduce),
		mapOutputKeys:    make([][]string, nMap),
		reduceOutputKeys: make([]string, nReduce),
	}
	for i, key := range inputKeys {
		c.mapTasks[i] = Task{
			State:     Idle,
			InputFile: key,
		}
	}
	// reduceTasks default to Idle (zero value). mapOutputKeys rows stay nil
	// until their task completes and reports keys which happens during runtime
	return c
}

// BlessedFinalKeys returns the set of blessed final-output keys, once the job
// is done. GC keeps exactly these and deletes everything else:
// orphaned losers AND now-useless intermediate objects alike.
func (c *Coordinator) BlessedFinalKeys() (map[string]bool, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.phase != PhaseDone {
		return nil, false
	}
	keep := make(map[string]bool, len(c.reduceOutputKeys))
	for _, k := range c.reduceOutputKeys {
		if k != "" {
			keep[k] = true
		}
	}
	return keep, true
}
