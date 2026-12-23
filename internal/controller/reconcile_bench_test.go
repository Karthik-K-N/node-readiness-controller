/*
Copyright The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	fakeclient "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	readinessv1alpha1 "sigs.k8s.io/node-readiness-controller/api/v1alpha1"
)

// apiCallCounter counts the requests a reconciler sends to the API server.
type apiCallCounter struct {
	get, list, create, update, patch, del, statusUpdate, statusPatch atomic.Int64
}

func (c *apiCallCounter) reset() {
	c.get.Store(0)
	c.list.Store(0)
	c.create.Store(0)
	c.update.Store(0)
	c.patch.Store(0)
	c.del.Store(0)
	c.statusUpdate.Store(0)
	c.statusPatch.Store(0)
}

func (c *apiCallCounter) total() int64 {
	return c.get.Load() + c.list.Load() + c.create.Load() + c.update.Load() + c.patch.Load() +
		c.del.Load() + c.statusUpdate.Load() + c.statusPatch.Load()
}

// report publishes per-iteration API call counts as benchmark metrics.
func (c *apiCallCounter) report(b *testing.B) {
	b.Helper()
	n := float64(b.N)
	b.ReportMetric(float64(c.get.Load())/n, "get/op")
	b.ReportMetric(float64(c.list.Load())/n, "list/op")
	b.ReportMetric(float64(c.create.Load()+c.update.Load()+c.patch.Load()+c.del.Load())/n, "write/op")
	b.ReportMetric(float64(c.statusUpdate.Load()+c.statusPatch.Load())/n, "statuswrite/op")
	b.ReportMetric(float64(c.total())/n, "apicalls/op")
}

// reconcileBenchEnv is a fake cluster with nodeCount nodes and ruleCount rules that all select every node.
// Rule i requires condition "bench-cond-i"; a node reports it True when (node+i) is even, so about half of
// the rule/node pairs are tainted and half are released.
type reconcileBenchEnv struct {
	nodeRec *NodeReconciler
	ruleRec *RuleReconciler
	calls   *apiCallCounter
}

func newReconcileBenchEnv(tb testing.TB, nodeCount, ruleCount int) *reconcileBenchEnv {
	tb.Helper()

	scheme := newTestScheme(tb)
	objs := make([]client.Object, 0, nodeCount+ruleCount)

	for i := range ruleCount {
		objs = append(objs, &readinessv1alpha1.NodeReadinessRule{
			ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("rule-%d", i), Generation: 1},
			Spec: readinessv1alpha1.NodeReadinessRuleSpec{
				Conditions: []readinessv1alpha1.ConditionRequirement{
					{Type: fmt.Sprintf("bench-cond-%d", i), RequiredStatus: corev1.ConditionTrue},
				},
				NodeSelector: metav1.LabelSelector{MatchLabels: map[string]string{"bench": "true"}},
				Taint: corev1.Taint{
					Key:    fmt.Sprintf("readiness.k8s.io/bench-%d", i),
					Effect: corev1.TaintEffectNoSchedule,
				},
			},
		})
	}
	for n := range nodeCount {
		node := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("node-%d", n), Labels: map[string]string{"bench": "true"}},
		}
		for i := range ruleCount {
			status := corev1.ConditionFalse
			if (n+i)%2 == 0 {
				status = corev1.ConditionTrue
			}
			node.Status.Conditions = append(node.Status.Conditions,
				corev1.NodeCondition{Type: corev1.NodeConditionType(fmt.Sprintf("bench-cond-%d", i)), Status: status})
		}
		objs = append(objs, node)
	}

	calls := &apiCallCounter{}
	base := fakeclient.NewClientBuilder().WithScheme(scheme).
		WithObjects(objs...).
		WithStatusSubresource(&readinessv1alpha1.NodeReadinessRule{}, &corev1.Node{}).
		Build()
	c := interceptor.NewClient(base, interceptor.Funcs{
		Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			calls.get.Add(1)
			return cl.Get(ctx, key, obj, opts...)
		},
		List: func(ctx context.Context, cl client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			calls.list.Add(1)
			return cl.List(ctx, list, opts...)
		},
		Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			calls.create.Add(1)
			return cl.Create(ctx, obj, opts...)
		},
		Update: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			calls.update.Add(1)
			return cl.Update(ctx, obj, opts...)
		},
		Patch: func(ctx context.Context, cl client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			calls.patch.Add(1)
			return cl.Patch(ctx, obj, patch, opts...)
		},
		Delete: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			calls.del.Add(1)
			return cl.Delete(ctx, obj, opts...)
		},
		SubResourceUpdate: func(ctx context.Context, cl client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			calls.statusUpdate.Add(1)
			return cl.SubResource(sub).Update(ctx, obj, opts...)
		},
		SubResourcePatch: func(ctx context.Context, cl client.Client, sub string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			calls.statusPatch.Add(1)
			return cl.SubResource(sub).Patch(ctx, obj, patch, opts...)
		},
	})

	controller := newBenchRuleReadinessController(c, scheme)
	return &reconcileBenchEnv{
		nodeRec: &NodeReconciler{Client: c, Scheme: scheme, Controller: controller},
		ruleRec: &RuleReconciler{Client: c, Scheme: scheme, Controller: controller},
		calls:   calls,
	}
}

func benchRuleReq(i int) ctrl.Request {
	return ctrl.Request{NamespacedName: types.NamespacedName{Name: fmt.Sprintf("rule-%d", i)}}
}

func benchNodeReq(i int) ctrl.Request {
	return ctrl.Request{NamespacedName: types.NamespacedName{Name: fmt.Sprintf("node-%d", i)}}
}

// converge reconciles every rule and node until the cluster reaches a steady state.
func (e *reconcileBenchEnv) converge(tb testing.TB, nodeCount, ruleCount int) {
	tb.Helper()
	ctx := context.Background()
	for range 2 {
		for i := range ruleCount {
			if _, err := e.ruleRec.Reconcile(ctx, benchRuleReq(i)); err != nil {
				tb.Fatalf("rule reconcile failed: %v", err)
			}
		}
		for n := range nodeCount {
			if _, err := e.nodeRec.Reconcile(ctx, benchNodeReq(n)); err != nil {
				tb.Fatalf("node reconcile failed: %v", err)
			}
		}
	}
}

// BenchmarkNodeReconcile measures one steady-state NodeReconciler.Reconcile against every rule.
func BenchmarkNodeReconcile(b *testing.B) {
	for _, nodeCount := range []int{100, 500} {
		for _, ruleCount := range []int{5, 20} {
			b.Run(fmt.Sprintf("nodes=%d/rules=%d", nodeCount, ruleCount), func(b *testing.B) {
				env := newReconcileBenchEnv(b, nodeCount, ruleCount)
				env.converge(b, nodeCount, ruleCount)
				ctx := context.Background()

				env.calls.reset()
				b.ReportAllocs()
				b.ResetTimer()
				for i := range b.N {
					if _, err := env.nodeRec.Reconcile(ctx, benchNodeReq(i%nodeCount)); err != nil {
						b.Fatalf("node reconcile failed: %v", err)
					}
				}
				b.StopTimer()
				env.calls.report(b)
			})
		}
	}
}

// BenchmarkRuleReconcile measures one steady-state RuleReconciler.Reconcile over all nodes.
func BenchmarkRuleReconcile(b *testing.B) {
	for _, nodeCount := range []int{100, 500} {
		for _, ruleCount := range []int{5, 20} {
			b.Run(fmt.Sprintf("nodes=%d/rules=%d", nodeCount, ruleCount), func(b *testing.B) {
				env := newReconcileBenchEnv(b, nodeCount, ruleCount)
				env.converge(b, nodeCount, ruleCount)
				ctx := context.Background()

				env.calls.reset()
				b.ReportAllocs()
				b.ResetTimer()
				for i := range b.N {
					if _, err := env.ruleRec.Reconcile(ctx, benchRuleReq(i%ruleCount)); err != nil {
						b.Fatalf("rule reconcile failed: %v", err)
					}
				}
				b.StopTimer()
				env.calls.report(b)
			})
		}
	}
}

// BenchmarkColdConvergence measures one pass from an empty state: every rule is reconciled
// (finalizer, status), every node is reconciled (taints), then every rule again (status).
// The reported metrics are per pass, so they show the total API cost of converging the cluster.
func BenchmarkColdConvergence(b *testing.B) {
	for _, size := range []struct{ nodes, rules int }{{100, 5}, {100, 20}, {300, 20}} {
		b.Run(fmt.Sprintf("nodes=%d/rules=%d", size.nodes, size.rules), func(b *testing.B) {
			ctx := context.Background()
			var total apiCallCounter
			b.ReportAllocs()
			for range b.N {
				b.StopTimer()
				env := newReconcileBenchEnv(b, size.nodes, size.rules)
				b.StartTimer()

				for i := range size.rules {
					if _, err := env.ruleRec.Reconcile(ctx, benchRuleReq(i)); err != nil {
						b.Fatalf("rule reconcile failed: %v", err)
					}
				}
				for n := range size.nodes {
					if _, err := env.nodeRec.Reconcile(ctx, benchNodeReq(n)); err != nil {
						b.Fatalf("node reconcile failed: %v", err)
					}
				}
				for i := range size.rules {
					if _, err := env.ruleRec.Reconcile(ctx, benchRuleReq(i)); err != nil {
						b.Fatalf("rule reconcile failed: %v", err)
					}
				}

				total.get.Add(env.calls.get.Load())
				total.list.Add(env.calls.list.Load())
				total.create.Add(env.calls.create.Load())
				total.update.Add(env.calls.update.Load())
				total.patch.Add(env.calls.patch.Load())
				total.del.Add(env.calls.del.Load())
				total.statusUpdate.Add(env.calls.statusUpdate.Load())
				total.statusPatch.Add(env.calls.statusPatch.Load())
			}
			total.report(b)
		})
	}
}
