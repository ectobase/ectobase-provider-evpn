// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fabric

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ectobase/ectobase/eri/subject"

	evpnv1alpha1 "github.com/ectobase/ectobase-provider-evpn/api/v1alpha1"
	"github.com/ectobase/ectobase-provider-evpn/pkg/routes"
)

// Subject is the backend's state of one network subject: its record's
// state and its committed attachments.
type Subject struct {
	MachineID, Interface string
	// Tracker is the subject's eri/subject state, its last delegation
	// included; nil before its first acquire, delegation or fence.
	Tracker *subject.SubjectState
	// Attachments are by id.
	Attachments   map[string]evpnv1alpha1.FabricAttachment
	AddressFences map[fenceKey]evpnv1alpha1.FabricAddressFence
	// version is the stored object's resourceVersion, "" before it is
	// stored.
	version string
}

// fenceKey is an address fence's node, and who set it: the base epoch of the
// cell's delegation, 0 for central.
type fenceKey struct {
	node string
	base int64
}

func keyOfFence(f evpnv1alpha1.FabricAddressFence) fenceKey { return fenceKey{f.Node, f.BaseEpoch} }

// sortedFences returns s's address fences by node, then by who set them.
func (s *Subject) sortedFences() []evpnv1alpha1.FabricAddressFence {
	return slices.SortedFunc(maps.Values(s.AddressFences), func(a, b evpnv1alpha1.FabricAddressFence) int {
		return cmp.Or(cmp.Compare(a.Node, b.Node), cmp.Compare(a.BaseEpoch, b.BaseEpoch))
	})
}

// cutOff returns the nodes an address fence of s stands for, sorted.
func (s *Subject) cutOff() []string {
	var nodes []string
	for _, f := range s.sortedFences() {
		if !f.Ended {
			nodes = append(nodes, f.Node)
		}
	}
	return slices.Compact(nodes)
}

// fencedAt returns the highest epoch a Fence of s with node's address
// covered, ended or not, and false if there was none.
func (s *Subject) fencedAt(node string) (upTo int64, ok bool) {
	for k, f := range s.AddressFences {
		if k.node == node {
			upTo, ok = max(upTo, f.UpTo), true
		}
	}
	return upTo, ok
}

// Key is the subject's name in its record, machine_id/interface.
func (s *Subject) Key() string { return s.MachineID + "/" + s.Interface }

// empty reports whether s holds nothing worth storing.
func (s *Subject) empty() bool {
	return s.Tracker == nil && len(s.Attachments) == 0 && len(s.AddressFences) == 0
}

func (s *Subject) clone() *Subject {
	out := *s
	if s.Tracker != nil {
		b, _ := json.Marshal(s.Tracker)
		out.Tracker = &subject.SubjectState{}
		_ = json.Unmarshal(b, out.Tracker)
	}
	out.Attachments = make(map[string]evpnv1alpha1.FabricAttachment, len(s.Attachments))
	for id, a := range s.Attachments {
		out.Attachments[id] = *a.DeepCopy()
	}
	out.AddressFences = make(map[fenceKey]evpnv1alpha1.FabricAddressFence, len(s.AddressFences))
	for n, f := range s.AddressFences {
		out.AddressFences[n] = *f.DeepCopy()
	}
	return &out
}

// record returns the subject's record: its epochs and its delegation.
func (s *Subject) record() (*subject.Record, error) { return subject.LoadRecord(s.Key(), s.Tracker) }

// delegation returns the subject's last delegation, nil if it never had one.
func (s *Subject) delegation() *subject.DelegationState {
	if s.Tracker == nil {
		return nil
	}
	return s.Tracker.Delegation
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
			string(x.Context) != string(y.Context) || x.Released != y.Released || x.Fenced != y.Fenced {
			return false
		}
	}
	if len(a.AddressFences) != len(b.AddressFences) {
		return false
	}
	for n, x := range a.AddressFences {
		if y, ok := b.AddressFences[n]; !ok || x.UpTo != y.UpTo || !x.Since.Equal(&y.Since) || x.Unfenced != y.Unfenced || x.Ended != y.Ended {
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
		atts[id] = routes.Attachment{ID: id, Epoch: a.Epoch, Node: a.Node, MAC: a.MAC, IP: a.IP, VNI: uint32(a.VNI), Released: a.Released, Suppressed: a.Fenced}
	}
	return routes.ForSubject(*s.Tracker, atts)
}

// ErrConflict is a Put of a subject that someone else stored meanwhile
// (its version is not the one it was read at), or created.
var ErrConflict = errors.New("stored by someone else")

// ErrDeposed is a write the store refused because a newer leader (a
// higher leader token) wrote the subject: this process is not the leader
// any more, whatever it believes.
var ErrDeposed = errors.New("deposed: a newer leader's token is stored")

// Store keeps the backend's subjects durably.
type Store interface {
	// Get returns the stored subject of key (machine_id/interface), nil if
	// there is none.
	Get(ctx context.Context, key string) (*Subject, error)
	// Claim returns every stored subject, each stamped with the writer's
	// leader token first: once it returned, a write of any of them by a
	// writer with a lower token is refused. ErrDeposed if one has a higher
	// token.
	// A subject that cannot be decoded is left out: the error is then its
	// DecodeError (joined), with every other subject returned all the same.
	Claim(ctx context.Context) ([]*Subject, error)
	// Changed returns, like Claim (read as stored, stamped first), the
	// subjects whose stored version is not the one in known (key to the
	// version the caller holds) or that known has not, and the keys of
	// known that are no longer stored. It may start from a cached view; what
	// it returns, it read as stored.
	// Undecodable subjects are left out as Claim leaves them out.
	Changed(ctx context.Context, known map[string]string) (changed []*Subject, gone []string, err error)
	// Put stores s, created or updated, and returns it as stored. An update
	// is conditional on the version s was read at: ErrConflict if not;
	// ErrDeposed if a newer leader wrote it.
	Put(ctx context.Context, s *Subject) (*Subject, error)
	// Delete deletes s, conditional on the version it was read at:
	// ErrConflict if not. A subject gone already is no error.
	Delete(ctx context.Context, s *Subject) error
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

// Claim returns every subject: a MemoryStore has one writer.
func (m *MemoryStore) Claim(context.Context) ([]*Subject, error) {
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
	Client client.Client
	// Cache, when set, is a cached view of the FabricSubjects of Namespace
	// (an informer): Changed starts from it. Nil: from Client.
	Cache     client.Reader
	Namespace string
	// LeaderToken is written into every FabricSubject: the leader's fencing
	// token (NextLeaderToken, drawn when it became the leader). The
	// apiserver refuses an update with a token below the stored one, so a
	// deposed leader cannot write a subject its successor claimed (Claim)
	// or wrote.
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

// Claim lists the FabricSubjects and stamps each with LeaderToken where its
// stored token is lower (an update at the version read, read again and
// retried on a conflict). Once it returned, the apiserver refuses every
// update of them by a writer with a lower token (the CRD's rule).
func (c *CRDStore) Claim(ctx context.Context) ([]*Subject, error) {
	var list evpnv1alpha1.FabricSubjectList
	if err := c.Client.List(ctx, &list, client.InNamespace(c.Namespace)); err != nil {
		return nil, err
	}
	out := make([]*Subject, 0, len(list.Items))
	var errs []error
	for i := range list.Items {
		obj, err := c.stamp(ctx, &list.Items[i])
		if err != nil {
			return nil, err
		}
		if obj == nil {
			continue // deleted meanwhile
		}
		s, err := fromObject(obj)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		out = append(out, s)
	}
	return out, errors.Join(errs...)
}

// stamp writes LeaderToken into obj unless it has it (or a higher one:
// ErrDeposed), and returns it as stored; nil if it is gone.
func (c *CRDStore) stamp(ctx context.Context, obj *evpnv1alpha1.FabricSubject) (*evpnv1alpha1.FabricSubject, error) {
	for attempt := 0; ; attempt++ {
		if obj.Spec.LeaderToken > c.LeaderToken {
			return nil, fmt.Errorf("FabricSubject %s has leader token %d, this writer %d: %w", obj.Name, obj.Spec.LeaderToken, c.LeaderToken, ErrDeposed)
		}
		if obj.Spec.LeaderToken == c.LeaderToken {
			return obj, nil
		}
		next := obj.DeepCopy()
		next.Spec.LeaderToken = c.LeaderToken
		err := c.Client.Update(ctx, next)
		if err == nil {
			return next, nil
		}
		if deposed(err) {
			return nil, fmt.Errorf("FabricSubject %s: %w: %w", obj.Name, ErrDeposed, err)
		}
		if !apierrors.IsConflict(err) || attempt >= 10 {
			return nil, fmt.Errorf("FabricSubject %s: stamping the leader token: %w", obj.Name, err)
		}
		obj = &evpnv1alpha1.FabricSubject{}
		if err := c.Client.Get(ctx, client.ObjectKeyFromObject(next), obj); apierrors.IsNotFound(err) {
			return nil, nil
		} else if err != nil {
			return nil, err
		}
	}
}

// deposed reports whether err is the CRD's refusal of a lower leader token.
func deposed(err error) bool {
	return apierrors.IsInvalid(err) && strings.Contains(err.Error(), "leader token never lowers")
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
		if deposed(err) {
			return nil, fmt.Errorf("subject %s: %w: %w", s.Key(), ErrDeposed, err)
		}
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
	obj.Spec.AddressFences = s.sortedFences()
	return obj, nil
}

func fromObject(obj *evpnv1alpha1.FabricSubject) (*Subject, error) {
	if obj.Spec.MachineID == "" || obj.Spec.Interface == "" {
		return nil, &DecodeError{Name: obj.Name, Err: errors.New("no machineID or interface")}
	}
	s := &Subject{MachineID: obj.Spec.MachineID, Interface: obj.Spec.Interface, Attachments: map[string]evpnv1alpha1.FabricAttachment{}, version: obj.ResourceVersion}
	if obj.Spec.Tracker != nil && len(obj.Spec.Tracker.Raw) > 0 {
		s.Tracker = &subject.SubjectState{}
		if err := json.Unmarshal(obj.Spec.Tracker.Raw, s.Tracker); err != nil {
			return nil, &DecodeError{Key: keyOf(obj), Name: obj.Name, Err: fmt.Errorf("tracker: %w", err)}
		}
	}
	for _, a := range obj.Spec.Attachments {
		s.Attachments[a.ID] = a
	}
	if len(obj.Spec.AddressFences) > 0 {
		s.AddressFences = map[fenceKey]evpnv1alpha1.FabricAddressFence{}
	}
	for _, f := range obj.Spec.AddressFences {
		s.AddressFences[keyOfFence(f)] = f
	}
	return s, nil
}

// DecodeError is a stored subject that cannot be decoded: Claim, Changed
// and Get leave it out (Get fails), and the backend keeps what it had of
// it, stale, while it serves every other subject.
type DecodeError struct {
	// Key is the subject's key, "" if even that cannot be told.
	Key, Name string
	Err       error
}

func (e *DecodeError) Error() string {
	return fmt.Sprintf("FabricSubject %s (subject %q) cannot be decoded: %v", e.Name, e.Key, e.Err)
}

func (e *DecodeError) Unwrap() error { return e.Err }

// undecodable returns the DecodeErrors err carries.
func undecodable(err error) []*DecodeError {
	var out []*DecodeError
	var walk func(error)
	walk = func(err error) {
		var d *DecodeError
		switch {
		case err == nil:
		case errors.As(err, &d) && d == err:
			out = append(out, d)
		default:
			if j, ok := err.(interface{ Unwrap() []error }); ok {
				for _, e := range j.Unwrap() {
					walk(e)
				}
			}
		}
	}
	walk(err)
	return out
}

// onlyUndecodable reports whether err is nothing but DecodeErrors.
func onlyUndecodable(err error) bool {
	if err == nil {
		return false
	}
	if j, ok := err.(interface{ Unwrap() []error }); ok {
		for _, e := range j.Unwrap() {
			if !onlyUndecodable(e) {
				return false
			}
		}
		return true
	}
	var d *DecodeError
	return errors.As(err, &d) && d == err
}

func (m *MemoryStore) Changed(_ context.Context, known map[string]string) ([]*Subject, []string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var changed []*Subject
	for _, k := range slices.Sorted(maps.Keys(m.subjects)) {
		if v, ok := known[k]; !ok || v != m.subjects[k].version {
			changed = append(changed, m.subjects[k].clone())
		}
	}
	var gone []string
	for k := range known {
		if _, ok := m.subjects[k]; !ok {
			gone = append(gone, k)
		}
	}
	return changed, gone, nil
}

// keyOf returns the subject key a FabricSubject's spec names.
func keyOf(obj *evpnv1alpha1.FabricSubject) string {
	return obj.Spec.MachineID + "/" + obj.Spec.Interface
}

// Changed lists the FabricSubjects from Cache (Client if nil). One whose
// version and leader token are those known needs nothing; any other, and
// every known one the list has not (a cache behind the backend's own
// create, or a subject deleted), is read from the apiserver, stamped as
// Claim stamps, and returned unless it is as known. A cache behind the
// backend's writes costs reads, never a step back: what is returned was
// read live.
func (c *CRDStore) Changed(ctx context.Context, known map[string]string) ([]*Subject, []string, error) {
	r := c.Cache
	if r == nil {
		r = c.Client
	}
	var list evpnv1alpha1.FabricSubjectList
	if err := r.List(ctx, &list, client.InNamespace(c.Namespace)); err != nil {
		return nil, nil, err
	}
	var changed []*Subject
	var gone []string
	var errs []error
	seen := make(map[string]bool, len(list.Items))
	check := func(key, name string) error {
		live := &evpnv1alpha1.FabricSubject{}
		err := c.Client.Get(ctx, client.ObjectKey{Namespace: c.Namespace, Name: name}, live)
		if apierrors.IsNotFound(err) {
			if _, ok := known[key]; ok {
				gone = append(gone, key)
			}
			return nil
		}
		if err != nil {
			return err
		}
		if live, err = c.stamp(ctx, live); err != nil || live == nil {
			return err
		}
		if v, ok := known[keyOf(live)]; ok && v == live.ResourceVersion {
			return nil
		}
		s, err := fromObject(live)
		if err != nil {
			errs = append(errs, err)
			return nil
		}
		changed = append(changed, s)
		return nil
	}
	for i := range list.Items {
		obj := &list.Items[i]
		key := keyOf(obj)
		seen[key] = true
		if v, ok := known[key]; ok && v == obj.ResourceVersion && obj.Spec.LeaderToken == c.LeaderToken {
			continue
		}
		if err := check(key, obj.Name); err != nil {
			return nil, nil, err
		}
	}
	for _, key := range slices.Sorted(maps.Keys(known)) {
		if seen[key] {
			continue
		}
		if err := check(key, ObjectName(key)); err != nil {
			return nil, nil, err
		}
	}
	return changed, gone, errors.Join(errs...)
}

func (m *MemoryStore) Delete(_ context.Context, s *Subject) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	old, ok := m.subjects[s.Key()]
	if !ok {
		return nil
	}
	if old.version != s.version {
		return fmt.Errorf("subject %s: %w", s.Key(), ErrConflict)
	}
	delete(m.subjects, s.Key())
	return nil
}

// Delete deletes the FabricSubject at the version s was read at: one a
// newer leader stamped meanwhile (another version) is ErrConflict.
func (c *CRDStore) Delete(ctx context.Context, s *Subject) error {
	obj := &evpnv1alpha1.FabricSubject{ObjectMeta: metav1.ObjectMeta{Namespace: c.Namespace, Name: ObjectName(s.Key())}}
	err := c.Client.Delete(ctx, obj, client.Preconditions{ResourceVersion: &s.version})
	if apierrors.IsConflict(err) {
		return fmt.Errorf("subject %s: %w: %w", s.Key(), ErrConflict, err)
	}
	return client.IgnoreNotFound(err)
}
