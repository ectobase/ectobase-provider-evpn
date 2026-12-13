// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// newNamespace creates a namespace with meta's generated name.
func newNamespace(t *testing.T, meta *metav1.ObjectMeta) string {
	t.Helper()
	ns := &corev1.Namespace{ObjectMeta: *meta}
	must(t, central.Client.Create(context.Background(), ns))
	return ns.Name
}
