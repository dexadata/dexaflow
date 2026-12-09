package execution

// Attempt names exactly one execution of a task instance: its run, its task,
// the try it is on and the attempt epoch the dispatcher claimed for it (ADR 0051
// amendment). The try alone is not enough: an infra re-place, a reschedule poke
// or a repeated dispatch starts a new execution on the same try, and only the
// epoch tells two pods of one try apart. A pod stamped before the epoch existed
// carries no epoch label and is epoch 0.
type Attempt struct {
	RunID        string
	TaskID       string
	TryNumber    int
	AttemptEpoch int
}
