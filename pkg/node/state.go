// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package node

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/ectobase/ectobase/eri/subject"

	"github.com/ectobase/ectobase-provider-evpn/pkg/evpncontext"
)

// StateVersion is the node.json format.
const StateVersion = 1

// Attachment is one attachment the agent plumbed.
type Attachment struct {
	MachineID string `json:"machineID"`
	Interface string `json:"interface"`
	Epoch     int64  `json:"epoch"`
	// Active: attached ACTIVE, or promoted since.
	Active bool `json:"active"`
	// Context is the grant's, and RequestContext its bytes, which tell a
	// repeated Attach from a changed one.
	Context        evpncontext.Context `json:"context"`
	RequestContext []byte              `json:"requestContext"`
	Tap            string              `json:"tap"`
	Queues         int                 `json:"queues"`
}

// Released is a detached attachment, kept so that a Promote of it stays a
// no-op (ERI §7.4).
type Released struct {
	MachineID string `json:"machineID"`
	Interface string `json:"interface"`
	Epoch     int64  `json:"epoch"`
}

// State is node.json: what the agent restores after a restart.
type State struct {
	Version int `json:"version"`
	// Boot is the boot of the host that the rest is of (sinceBoot). Empty in a
	// file of a version that did not record it.
	Boot string `json:"boot,omitempty"`
	// VTEP is the address the attachments were plumbed with: it is in their
	// bindings, which must not change for their life (ERI §7.6).
	VTEP        string                          `json:"vtep,omitempty"`
	Attachments map[string]Attachment           `json:"attachments,omitempty"`
	Released    map[string]Released             `json:"released,omitempty"`
	Subjects    map[string]subject.SubjectState `json:"subjects,omitempty"`
}

func newState() *State {
	return &State{Version: StateVersion, Attachments: map[string]Attachment{}, Released: map[string]Released{}, Subjects: map[string]subject.SubjectState{}}
}

// loadState reads dir/node.json; a missing file is an empty state.
func loadState(dir string) (*State, error) {
	b, err := os.ReadFile(filepath.Join(dir, "node.json"))
	if errors.Is(err, fs.ErrNotExist) {
		return newState(), nil
	}
	if err != nil {
		return nil, err
	}
	st := newState()
	if err := json.Unmarshal(b, st); err != nil {
		return nil, fmt.Errorf("node.json: %w", err)
	}
	if st.Version > StateVersion {
		return nil, fmt.Errorf("node.json: version %d is newer than %d", st.Version, StateVersion)
	}
	return st, nil
}

// temporary begins the name of the file that save renames to node.json.
const temporary = ".node.json-"

// removeTemporary removes the files that a save left which was cut off, as by a
// crash. No save may run.
func removeTemporary(dir string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	var errs []error
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), temporary) && e.Type().IsRegular() {
			errs = append(errs, os.Remove(filepath.Join(dir, e.Name())))
		}
	}
	return errors.Join(errs...)
}

// save writes st to dir/node.json atomically: a temporary file, synced,
// renamed over it, and the directory synced.
func (st *State) save(dir string) error {
	b, err := json.MarshalIndent(st, "", "  ")
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, temporary)
	if err != nil {
		return err
	}
	defer func() { _ = os.Remove(tmp.Name()) }()
	_, err = tmp.Write(b)
	if err == nil {
		err = tmp.Sync()
	}
	if cerr := tmp.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	if err := os.Rename(tmp.Name(), filepath.Join(dir, "node.json")); err != nil {
		return err
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer func() { _ = d.Close() }()
	return d.Sync()
}

// bootID is the kernel's id of the host's present boot. A container reads the
// host's: the file is of no namespace.
func bootID() (string, error) {
	b, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	return strings.TrimSpace(string(b)), err
}

// tracker returns a node-tier tracker with st's subjects.
func (st *State) tracker() (*subject.Tracker, error) {
	t := subject.NewTracker(subject.NodeTier)
	for k, s := range st.Subjects {
		if err := t.Restore(k, s); err != nil {
			return nil, err
		}
	}
	return t, nil
}

// clone returns a deep copy of st.
func (st *State) clone() *State {
	b, _ := json.Marshal(st)
	out := newState()
	_ = json.Unmarshal(b, out)
	return out
}

// equal reports whether st and o are the same state.
func (st *State) equal(o *State) bool {
	a, errA := json.Marshal(st)
	b, errB := json.Marshal(o)
	return errA == nil && errB == nil && bytes.Equal(a, b)
}
