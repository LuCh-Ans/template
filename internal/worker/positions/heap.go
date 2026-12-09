package positions

// taskHeap — минимальная куча по возрасту поездки. index позволяет отменить
// ожидающую задачу без поиска по куче. Самую свежую ищем только при переполнении.
type taskHeap []*task

func (h taskHeap) Len() int { return len(h) }

func (h taskHeap) Less(i, j int) bool {
	if h[i].trip.LastActivity.Equal(h[j].trip.LastActivity) {
		return h[i].sequence < h[j].sequence
	}
	return h[i].trip.LastActivity.Before(h[j].trip.LastActivity)
}

func (h taskHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index = i
	h[j].index = j
}

func (h *taskHeap) Push(value any) {
	job := value.(*task)
	job.index = len(*h)
	*h = append(*h, job)
}

func (h *taskHeap) Pop() any {
	old := *h
	last := len(old) - 1
	job := old[last]
	old[last] = nil
	job.index = -1
	*h = old[:last]
	return job
}
