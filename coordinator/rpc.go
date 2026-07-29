package coordinator

import "time"

type TaskType int

const (
	TaskWait TaskType = iota
	TaskMap
	TaskReduce
	TaskExit
)

type RequestTaskArgs struct {
}

type RequestTaskReply struct {
	Type       TaskType
	TaskNumber int
	NReduce    int      // map only: how many partition buckets to write
	InputFile  string   // map only
	InputKeys  []string // reduce only: the M blessed intermediate keys (column Y)
}

type ReportTaskDoneArgs struct {
	Type       TaskType
	TaskNumber int
	OutputKeys []string // map: R blessed keys (row X). reduce: 1 key. Explicit.
}

type ReportTaskDoneReply struct {
}

func pickIdle(tasks []Task) (int, bool) {
	for i := range tasks {
		if tasks[i].State == Idle {
			return i, true
		}
	}
	return 0, false
}

func (c *Coordinator) RequestTask(args *RequestTaskArgs, reply *RequestTaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	switch c.phase {
	case PhaseMap:
		if n, ok := pickIdle(c.mapTasks); ok {
			c.mapTasks[n].State = InProgress
			c.mapTasks[n].StartTime = time.Now()
			reply.Type = TaskMap
			reply.TaskNumber = n
			reply.NReduce = c.nReduce
			reply.InputFile = c.mapTasks[n].InputFile
			return nil
		}
		reply.Type = TaskWait

	case PhaseReduce:
		if n, ok := pickIdle(c.reduceTasks); ok {
			c.reduceTasks[n].State = InProgress
			c.reduceTasks[n].StartTime = time.Now()
			reply.Type = TaskReduce
			reply.TaskNumber = n
			reply.InputKeys = c.columnKeys(n)
			return nil
		}
		reply.Type = TaskWait

	case PhaseDone:
		reply.Type = TaskExit
	}
	return nil
}

// columnKeys gathers the blessed key from every map task for partition y.
// Caller must hold c.mu. Safe only in PhaseReduce, where every map row is
// guaranteed populated (phase advances only when all maps completed).
func (c *Coordinator) columnKeys(y int) []string {
	keys := make([]string, c.nMap)
	for x := 0; x < c.nMap; x++ {
		keys[x] = c.mapOutputKeys[x][y]
	}
	return keys
}

func (c *Coordinator) ReportTaskDone(args *ReportTaskDoneArgs, reply *ReportTaskDoneReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	switch args.Type {
	case TaskMap:
		if args.TaskNumber < 0 || args.TaskNumber > c.nMap {
			return nil
		}
		if c.mapTasks[args.TaskNumber].State == Completed {
			return nil // duplicate/late report: ignore, its objects orphaned
		}

		c.mapOutputKeys[args.TaskNumber] = args.OutputKeys
		c.mapTasks[args.TaskNumber].State = Completed
		c.completedMaps++
		if c.completedMaps == c.nMap {
			c.phase = PhaseReduce
		}

	case TaskReduce:
		if args.TaskNumber < 0 || args.TaskNumber > c.nReduce {
			return nil
		}

		if c.reduceTasks[args.TaskNumber].State == Completed {
			return nil
		}

		if len(args.OutputKeys) > 0 {
			c.reduceOutputKeys[args.TaskNumber] = args.OutputKeys[0]
		}
		c.reduceTasks[args.TaskNumber].State = Completed
		c.completedReduces++
		if c.completedReduces == c.nReduce {
			c.phase = PhaseDone
		}
	}
	return nil
}

func reclaim(tasks []Task, now time.Time) {
	for i := range tasks {
		if tasks[i].State == InProgress && now.Sub(tasks[i].StartTime) > taskTimeout {
			tasks[i].State = Idle
		}
	}
}

func (c *Coordinator) Sweep() {
	for {
		time.Sleep(time.Second) // sleep OUTSIDE the lock
		c.mu.Lock()
		if c.phase == PhaseDone {
			c.mu.Unlock()
			return
		}
		now := time.Now()
		reclaim(c.mapTasks, now)
		reclaim(c.reduceTasks, now)
		c.mu.Unlock()
	}
}

func (c *Coordinator) Done() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.phase == PhaseDone
}

// ResultKeys returns the R blessed final-output keys once the job is done.
// This is how a consumer finds the answer: there is no canonical mr-out-Y
// name, so the coordinator's registry is the sole source of truth.
func (c *Coordinator) ResultKeys() ([]string, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.phase != PhaseDone {
		return nil, false
	}
	out := make([]string, len(c.reduceOutputKeys))
	copy(out, c.reduceOutputKeys)
	return out, true
}
