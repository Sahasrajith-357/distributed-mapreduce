package coordinator

import (
	"log"

	"distributed-mapreduce/s3store"
)

// GarbageCollect deletes every object in the bucket that is not a blessed
// final-output key. SAFE ONLY POST-JOB: it must be called after the job is
// Done, when the registry is frozen and no worker is writing so that "not
// blessed" reliably means "garbage" and never "in-flight". Running this while
// the job is live would delete in-progress attempts' objects.
func GarbageCollect(store *s3store.S3Store, keep map[string]bool) (int, error) {
	// List every object under the mr- prefix (both intermediate mr-X-Y-* and
	// final mr-out-*). List paginates internally, so this is complete even
	// past 1000 objects.
	all, err := store.List("mr-")
	if err != nil {
		return 0, err
	}

	deleted := 0
	for _, key := range all {
		if keep[key] {
			continue // blessed final output: keep it
		}
		if err := store.Delete(key); err != nil {
			// Log and continue: a failed delete leaves a harmless orphan, not
			// a correctness problem. GC is best-effort cleanup, not critical path.
			log.Printf("gc: delete %s: %v", key, err)
			continue
		}
		deleted++
	}
	return deleted, nil
}
