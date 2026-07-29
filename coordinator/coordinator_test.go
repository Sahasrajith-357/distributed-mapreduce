package coordinator

import "testing"

// Drives a full map→reduce cycle and checks the registry ends up correct.
func TestFullCycleBlessesKeys(t *testing.T) {
	c := NewCoordinator([]string{"a.txt", "b.txt"}, 3) // M=2, R=3

	// Both map tasks request work.
	for i := 0; i < 2; i++ {
		reply := RequestTaskReply{}
		c.RequestTask(&RequestTaskArgs{}, &reply)
		if reply.Type != TaskMap {
			t.Fatalf("map req %d: got type %v, want TaskMap", i, reply.Type)
		}
		if reply.NReduce != 3 {
			t.Fatalf("map req %d: NReduce %d, want 3", i, reply.NReduce)
		}
	}

	// A third request now, before any completion, must Wait since all assigned.
	reply := RequestTaskReply{}
	c.RequestTask(&RequestTaskArgs{}, &reply)
	if reply.Type != TaskWait {
		t.Fatalf("third map req: got %v, want TaskWait", reply.Type)
	}

	// Map task 0 completes, reporting its 3 blessed keys.
	c.ReportTaskDone(&ReportTaskDoneArgs{
		Type: TaskMap, TaskNumber: 0,
		OutputKeys: []string{"mr-0-0-tokA", "mr-0-1-tokA", "mr-0-2-tokA"},
	}, &ReportTaskDoneReply{})

	// Still in map phase, one map is outstanding.
	if c.phase != PhaseMap {
		t.Fatalf("phase advanced early with 1 map outstanding")
	}

	// Map task 1 completes.
	c.ReportTaskDone(&ReportTaskDoneArgs{
		Type: TaskMap, TaskNumber: 1,
		OutputKeys: []string{"mr-1-0-tokB", "mr-1-1-tokB", "mr-1-2-tokB"},
	}, &ReportTaskDoneReply{})

	// Now phase must be Reduce.
	if c.phase != PhaseReduce {
		t.Fatalf("phase %v after all maps done, want PhaseReduce", c.phase)
	}

	// Reduce task 1 is requested. it must receive COLUMN 1: the y=1 key
	// from every map task, in map-task order.
	rReply := RequestTaskReply{}
	// Drain reduce tasks until we get number 1 (order isn't guaranteed).
	var got RequestTaskReply
	for i := 0; i < 3; i++ {
		rr := RequestTaskReply{}
		c.RequestTask(&RequestTaskArgs{}, &rr)
		if rr.Type == TaskReduce && rr.TaskNumber == 1 {
			got = rr
		}
	}
	_ = rReply
	want := []string{"mr-0-1-tokA", "mr-1-1-tokB"}
	if len(got.InputKeys) != 2 || got.InputKeys[0] != want[0] || got.InputKeys[1] != want[1] {
		t.Fatalf("reduce 1 InputKeys = %v, want %v", got.InputKeys, want)
	}
}

// The idempotence guard: a duplicate/late map report must not overwrite the
// blessed keys and must not double-count.
func TestDuplicateMapReportIgnored(t *testing.T) {
	c := NewCoordinator([]string{"a.txt"}, 2) // M=1, R=2

	c.ReportTaskDone(&ReportTaskDoneArgs{
		Type: TaskMap, TaskNumber: 0,
		OutputKeys: []string{"mr-0-0-winner", "mr-0-1-winner"},
	}, &ReportTaskDoneReply{})

	if c.completedMaps != 1 {
		t.Fatalf("completedMaps = %d after first report, want 1", c.completedMaps)
	}

	// A stale second report from a zombie worker with DIFFERENT keys.
	c.ReportTaskDone(&ReportTaskDoneArgs{
		Type: TaskMap, TaskNumber: 0,
		OutputKeys: []string{"mr-0-0-loser", "mr-0-1-loser"},
	}, &ReportTaskDoneReply{})

	if c.completedMaps != 1 {
		t.Fatalf("completedMaps = %d after duplicate, want 1 (double-count bug)", c.completedMaps)
	}
	if c.mapOutputKeys[0][0] != "mr-0-0-winner" {
		t.Fatalf("blessed key overwritten by zombie: got %v", c.mapOutputKeys[0][0])
	}
}

// The eleven-second zombie: a task reset to Idle by timeout still accepts a
// late completion (idle→completed is a legal arrow).
func TestLateReportOnReclaimedTaskAccepted(t *testing.T) {
	c := NewCoordinator([]string{"a.txt"}, 1)

	// Assign it, then simulate the sweeper reclaiming it.
	rr := RequestTaskReply{}
	c.RequestTask(&RequestTaskArgs{}, &rr)
	c.mapTasks[0].State = Idle // sweeper would do this after 10s

	// The original (slow, not dead) worker finally reports.
	c.ReportTaskDone(&ReportTaskDoneArgs{
		Type: TaskMap, TaskNumber: 0,
		OutputKeys: []string{"mr-0-0-late"},
	}, &ReportTaskDoneReply{})

	if c.mapTasks[0].State != Completed {
		t.Fatalf("late report on reclaimed task not accepted; state %v", c.mapTasks[0].State)
	}
}
