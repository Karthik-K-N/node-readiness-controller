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
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// newBenchRuleReadinessController builds the controller for reconcile benchmarks.
// To run these benchmarks against main, copy reconcile_bench_test.go there and add
// `ruleCache: make(map[string]*readinessv1alpha1.NodeReadinessRule)` to the literal below,
// since main still has the rule cache.
func newBenchRuleReadinessController(c client.Client, scheme *runtime.Scheme) *RuleReadinessController {
	return &RuleReadinessController{
		Client:             c,
		Scheme:             scheme,
		clientset:          fake.NewSimpleClientset(),
		configMapNamespace: "default",
		EventRecorder:      &events.FakeRecorder{},
	}
}
