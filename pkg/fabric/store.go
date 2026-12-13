// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fabric

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"sync"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ectobase/ectobase/eri/subject"

	evpnv1alpha1 "github.com/ectobase/ectobase-provider-evpn/api/v1alpha1"
	"github.com/ectobase/ectobase-provider-evpn/pkg/routes"
)

// Subject is the backend's state of one network subject: its tracker
// state and its committed attachments.
type Subject struct {
	MachineID, Interface string
	// Tracker is the subject's eri/subject state; nil before its first
	// acquire, fence or release.
	Tracker *subject.SubjectState
	// Attachments are by id.
	Attachments map[string]evpnv1alpha1.FabricAttachment
	// version is the stored object's resourceVersion, "" before it is
	// stored.
	version string
}

// Key is the subject's tracker key, machine_id/interface.
func (s *Subject) Key() string { return s.MachineID + "/" + s.Interface }

// empty reports whether s holds nothing worth storing.
func (s *Subject) empty() bool { return s.Tracker == nil && len(s.Attachments) == 0 }

func (s *Subject) clone() *Subject {
	out := *s
	if s.Tracker != nil {
		b, _ := json.Marshal(s.Tracker)
		out.Tracker = &subject.SubjectState{}
		_ = json.Unmarshal(b, out.Tracker)
	}
	out.Attachments = maps.Clone(s.Attachments)
	if out.Attachments == nil {
		out.Attachments = map[string]evpnv1alpha1.FabricAttachment{}
	}
	return &out
}

// tracker returns a backend-tier tracker holding s's state.
func (s *Subject) tracker() (*subject.Tracker, error) {
	t := subject.NewTracker(subject.BackendTier)
	if s.Tracker != nil {
		if err := t.Restore(s.Key(), *s.Tracker); err != nil {
			return nil, err
		}
	}
	return t, nil
}

// setTracker stores t's state of s.
func (s *Subject) setTracker(t *subject.Tracker) {
	if st, ok := t.Snapshot(s.Key()); ok {
		s.Tracker = &st
	} else {
		s.Tracker = nil
	}
}

// same reports whether a and b hold the same state.
func same(a, b *Subject) bool {
	ja, _ := json.Marshal(a.Tracker)
	jb, _ := json.Marshal(b.Tracker)
	if string(ja) != string(jb) || len(a.Attachments) != len(b.Attachments) {
		return false
	}
	for id, x := range a.Attachments {
		y, ok := b.Attachments[id]
		if !ok || x.Epoch != y.Epoch || x.Node != y.Node || x.MAC != y.MAC || x.IP != y.IP || x.VNI != y.VNI ||
			string(x.Context) != string(y.Context) || x.Released != y.Released || x.Suppressed != y.Suppressed || x.Fenced != y.Fenced {
			return false
		}
	}
	return true
}

// routes returns the MAC/IP routes s originates.
func (s *Subject) routes() []routes.Route {
	if s.Tracker == nil {
		return nil
	}
	atts := make(map[string]routes.Attachment, len(s.Attachments))
	for id, a := range s.Attachments {
		atts[id] = routes.Attachment{ID: id, Epoch: a.Epoch, Node: a.Node, MAC: a.MAC, IP: a.IP, VNI: uint32(a.VNI), Released: a.Released, Suppressed: a.Suppressed || a.Fenced}
	}
	return routes.ForSubject(*s.Tracker, atts)
}

// ErrConflict is a Put of a subject that someone else stored meanwhile
// (its version is not the one it was read at), or created.
var ErrConflict = errors.New("stored by someone else")

// Store keeps the backend's subjects durably.
type Store interface {
	// Get returns the stored subject of key (machine_id/interface), nil if
	// there is none.
	Get(ctx context.Context, key string) (*Subject, error)
	// List returns every stored subject.
	List(ctx context.Context) ([]*Subject, error)
	// Put stores s, created or updated, and returns it as stored. An update
	// is conditional on the version s was read at: ErrConflict if not.
	Put(ctx context.Context, s *Subject) (*Subject, error)
}

// MemoryStore is a Store in memory, for tests.
type MemoryStore struct {
	mu       sync.Mutex
	subjects map[string]*Subject
	n        int
	// Fail, when set, is returned by every Put, which stores nothing.
	Fail error
	// Lose, when set, is returned by every Put after it stored the subject:
	// a write whose outcome the writer never learnt (a timeout after the
	// commit).
	Lose error
}

// NewMemoryStore returns an empty MemoryStore.
func NewMemoryStore() *MemoryStore { return &MemoryStore{subjects: map[string]*Subject{}} }

func (m *MemoryStore) Get(_ context.Context, key string) (*Subject, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if s, ok := m.subjects[key]; ok {
		return s.clone(), nil
	}
	return nil, nil
}

func (m *MemoryStore) List(context.Context) ([]*Subject, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []*Subject
	for _, k := range slices.Sorted(maps.Keys(m.subjects)) {
		out = append(out, m.subjects[k].clone())
	}
	return out, nil
}

func (m *MemoryStore) Put(_ context.Context, s *Subject) (*Subject, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.Fail != nil {
		return nil, m.Fail
	}
	if old, ok := m.subjects[s.Key()]; ok && old.version != s.version || !ok && s.version != "" {
		return nil, fmt.Errorf("subject %s: %w", s.Key(), ErrConflict)
	}
	m.n++
	out := s.clone()
	out.version = strconv.Itoa(m.n)
	m.subjects[s.Key()] = out
	if m.Lose != nil {
		return nil, m.Lose
	}
	return out.clone(), nil
}

// CRDStore keeps each subject in a FabricSubject in one namespace.
type CRDStore struct {
	Client    client.Client
	Namespace string
	// LeaderToken is written into every FabricSubject: the leader's fencing
	// token (the leader-election Lease's leaseTransitions when it became the
	// leader). The apiserver refuses a write with a token below the stored
	// one, so a deposed leader cannot undo its successor's writes.
	LeaderToken int64
}

// ObjectName is the FabricSubject name of the subject key: fs- and the
// first 32 hex digits of its SHA-256.
func ObjectName(key string) string {
	sum := sha256.Sum256([]byte(key))
	return "fs-" + hex.EncodeToString(sum[:16])
}

func (c *CRDStore) Get(ctx context.Context, key string) (*Subject, error) {
	obj := &evpnv1alpha1.FabricSubject{}
	err := c.Client.Get(ctx, client.ObjectKey{Namespace: c.Namespace, Name: ObjectName(key)}, obj)
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return fromObject(obj)
}

func (c *CRDStore) List(ctx context.Context) ([]*Subject, error) {
	var list evpnv1alpha1.FabricSubjectList
	if err := c.Client.List(ctx, &list, client.InNamespace(c.Namespace)); err != nil {
		return nil, err
	}
	out := make([]*Subject, 0, len(list.Items))
	for i := range list.Items {
		s, err := fromObject(&list.Items[i])
		if err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, nil
}

func (c *CRDStore) Put(ctx context.Context, s *Subject) (*Subject, error) {
	obj, err := toObject(s, c.Namespace)
	if err != nil {
		return nil, err
	}
	obj.Spec.LeaderToken = c.LeaderToken
	if s.version == "" {
		err = c.Client.Create(ctx, obj)
	} else {
		obj.ResourceVersion = s.version
		err = c.Client.Update(ctx, obj)
	}
	if err != nil {
		if apierrors.IsConflict(err) || apierrors.IsAlreadyExists(err) {
			return nil, fmt.Errorf("subject %s: %w (two backends?): %w", s.Key(), ErrConflict, err)
		}
		return nil, err
	}
	return fromObject(obj)
}

func toObject(s *Subject, namespace string) (*evpnv1alpha1.FabricSubject, error) {
	obj := &evpnv1alpha1.FabricSubject{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: ObjectName(s.Key())},
		Spec:       evpnv1alpha1.FabricSubjectSpec{MachineID: s.MachineID, Interface: s.Interface},
	}
	if s.Tracker != nil {
		raw, err := json.Marshal(s.Tracker)
		if err != nil {
			return nil, err
		}
		obj.Spec.Tracker = &runtime.RawExtension{Raw: raw}
	}
	for _, id := range slices.Sorted(maps.Keys(s.Attachments)) {
		obj.Spec.Attachments = append(obj.Spec.Attachments, s.Attachments[id])
	}
	return obj, nil
}

func fromObject(obj *evpnv1alpha1.FabricSubject) (*Subject, error) {
	s := &Subject{MachineID: obj.Spec.MachineID, Interface: obj.Spec.Interface, Attachments: map[string]evpnv1alpha1.FabricAttachment{}, version: obj.ResourceVersion}
	if obj.Spec.Tracker != nil && len(obj.Spec.Tracker.Raw) > 0 {
		s.Tracker = &subject.SubjectState{}
		if err := json.Unmarshal(obj.Spec.Tracker.Raw, s.Tracker); err != nil {
			return nil, fmt.Errorf("FabricSubject %s: tracker: %w", obj.Name, err)
		}
	}
	for _, a := range obj.Spec.Attachments {
		s.Attachments[a.ID] = a
	}
	return s, nil
}
