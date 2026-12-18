package executor

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

// fakePodAPI is a minimal apiserver for the pod calls of the sweep: the
// pod LIST of the task pods and the per-pod DELETE, each answered after a
// fixed round trip, so the real client-go rate limiter and concurrency are
// exercised (the fake clientset serializes every call under one lock).
type fakePodAPI struct {
	srv     *httptest.Server
	rtt     time.Duration
	mu      sync.Mutex
	pods    map[string]corev1.Pod
	deletes atomic.Int64
	lists   atomic.Int64
	active  atomic.Int32
	peak    atomic.Int32
}

func newFakePodAPI(tb testing.TB, pods []corev1.Pod, rtt time.Duration) *fakePodAPI {
	tb.Helper()
	f := &fakePodAPI{rtt: rtt, pods: map[string]corev1.Pod{}}
	for _, p := range pods {
		f.pods[p.Name] = p
	}
	f.srv = httptest.NewServer(http.HandlerFunc(f.serve))
	tb.Cleanup(f.srv.Close)
	return f
}

// add puts more pods in the fake cluster.
func (f *fakePodAPI) add(pods ...corev1.Pod) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, p := range pods {
		f.pods[p.Name] = p
	}
}

// size is the number of pods left in the fake cluster.
func (f *fakePodAPI) size() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.pods)
}

func (f *fakePodAPI) clientset(tb testing.TB, qps float32, burst int) kubernetes.Interface {
	tb.Helper()
	cs, err := kubernetes.NewForConfig(&rest.Config{Host: f.srv.URL, QPS: qps, Burst: burst})
	if err != nil {
		tb.Fatal(err)
	}
	return cs
}

func (f *fakePodAPI) serve(w http.ResponseWriter, req *http.Request) {
	n := f.active.Add(1)
	for {
		p := f.peak.Load()
		if n <= p || f.peak.CompareAndSwap(p, n) {
			break
		}
	}
	defer f.active.Add(-1)
	time.Sleep(f.rtt)
	const prefix = "/api/v1/namespaces/leoflow/pods"
	w.Header().Set("Content-Type", "application/json")
	switch {
	case req.Method == http.MethodGet && req.URL.Path == prefix:
		f.lists.Add(1)
		f.mu.Lock()
		list := corev1.PodList{TypeMeta: metav1.TypeMeta{Kind: "PodList", APIVersion: "v1"}}
		for _, p := range f.pods {
			list.Items = append(list.Items, p)
		}
		f.mu.Unlock()
		_ = json.NewEncoder(w).Encode(list)
	case req.Method == http.MethodDelete && strings.HasPrefix(req.URL.Path, prefix+"/"):
		f.deletes.Add(1)
		f.mu.Lock()
		delete(f.pods, strings.TrimPrefix(req.URL.Path, prefix+"/"))
		f.mu.Unlock()
		_ = json.NewEncoder(w).Encode(metav1.Status{TypeMeta: metav1.TypeMeta{Kind: "Status", APIVersion: "v1"}, Status: metav1.StatusSuccess})
	default:
		http.Error(w, "unexpected call "+req.Method+" "+req.URL.Path, http.StatusNotImplemented)
	}
}

// agedPodList is agedPods as values, for the fake apiserver.
func agedPodList(n int, now time.Time) []corev1.Pod {
	out := make([]corev1.Pod, 0, n)
	for _, obj := range agedPods(n, now) {
		out = append(out, *obj.(*corev1.Pod))
	}
	return out
}
